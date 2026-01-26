/* eslint-disable no-console */
/* global palabra, strFormat, appendContainerHTML */

const timeoutMs = 8000;
const resolverMap = new Map();

//#region Responses and Promises

function deferredPromise(callPromise, callKey) {
  let id;
  const executor = (resolve, reject) => {
    resolverMap.set(callKey, resolve);
    id = setTimeout(() => {
      clearTimeout(id);
      resolverMap.delete(callKey);
      reject(strFormat(window.globalStrings.Interop_TimedOutAfterMSecs, timeoutMs));
    }, timeoutMs);
  };
  const deferred = new Promise(executor);
  return callPromise.then((success) => {
    if (success) {
      return deferred;
    } else {
      clearTimeout(id);
      return Promise.reject(window.globalStrings.Interop_CouldNotContact);
    }
  });
}

function handleResponse(eventName, data) {
  const msg = JSON.parse(data);
  const callKey = `${eventName}:${msg.correlation.id}`;
  const resolve = resolverMap.get(callKey);
  if (resolve) {
    resolverMap.delete(callKey);
    resolve(msg.payload);
  }
}

//#endregion

// the workStationGuid may be null, indicating a non-local client, in which case the sseClientId received will be a GUID
function _connect(workStationGuid, clientType) {
  const connectPromise = new Promise((resolve, reject) => {
    console.log(`SmartClinicConnector Starting. ${clientType ? 'Local' : 'Remote'} connection.`);

    let eventSource;
    try {
      eventSource = new EventSource(
        `/SmartClinic/GetEvents?wkstGuid=${workStationGuid}&clientType=${clientType}`,
        { withCredentials: true }
      );
    } catch (error) {
      reject(error);
      return;
    }

    eventSource.onopen = () => {
      console.log(`SmartClinicConnector Open. ${clientType ? 'Local' : 'Remote'} connection.`);
    };

    eventSource.onerror = () => {
      isLocal = false;
      console.log(`SmartClinicConnector Error. ${clientType ? 'Local' : 'Remote'} connection.`);
      if (!window.desktopInteropDisabled) {
        const event = new CustomEvent('mosaiq-error', {
          bubbles: true,
          composed: true,
          detail: {}
        });
        window.dispatchEvent(event);
      }
    };

    function doClose() {
      scConnector = null;
      eventSource.close();
      workStationClientId = null;
      if (workStationClientIdTimer) {
        window.clearTimeout(workStationClientIdTimer);
        workStationClientIdTimer = null;
      }
      window.localStorage.removeItem(_workStationClientIdKey);

      if (!window.desktopInteropDisabled) {
        const event = new CustomEvent('mosaiq-closed', {
          bubbles: true,
          composed: true,
          detail: {}
        });
        window.dispatchEvent(event);
      }
    }

    eventSource.addEventListener('##close', () => {
      doClose();
      console.log(`SmartClinicConnector Closed. ${clientType ? 'Local' : 'Remote'} connection.`);
    });

    // we will only wait timeoutMs milliseconds for getting the '##setClientId' message
    const id = setTimeout(() => {
      window.clearTimeout(id);
      reject(strFormat(window.globalStrings.Interop_TimedOutAfterMSecs, timeoutMs));
      const event = new CustomEvent('mosaiq-error', {
        bubbles: true,
        composed: true,
        detail: {}
      });
      window.dispatchEvent(event);
    }, timeoutMs);

    // the client id returned here is a GUID for remote clients (Mobile), and a short client id for local clients (SmartClinic Desktop);
    eventSource.addEventListener('##setSubscriberId', (event) => {
      window.clearTimeout(id);

      const msgParts = event.data.split('\n');
      const smartClinicClientId = msgParts[0];
      const clientIdTimeoutMSecs = msgParts[1] || 0;

      isLocal = !!clientType;
      if (!isLocal) {
        workStationClientId = null; // in the mobile case we actually received the work station GUID
        // we are a remote (mobile) client, we remember our work station GUID for repeated connections
        window.localStorage.setItem(_workStationGuidKey, smartClinicClientId);
        if (!workStationClientIdTimer) {
          workStationClientIdTimer = window.setTimeout(() => {
            doClose();
            console.log(`SmartClinicConnector Timed out. ${clientType ? 'Local' : 'Remote'} connection.`);
          }, clientIdTimeoutMSecs);
        }
      } else {
        const suffixIndex = smartClinicClientId.lastIndexOf(`-${clientType}`);
        workStationClientId = smartClinicClientId.substring(0, suffixIndex);
      }

      console.log(`Received SSE client id: ${smartClinicClientId} for ${clientType ? 'local' : 'remote'} client.`);
      resolve(eventSource);

      if (!window.desktopInteropDisabled) {
        const newEvent = new CustomEvent('mosaiq-connected', {
          bubbles: true,
          composed: true,
          detail: {}
        });
        window.dispatchEvent(newEvent);
      }

      console.log(`SmartClinicConnector Client Id ${smartClinicClientId}.`);
    });
  });

  return connectPromise;
}

export class MessageHubApi {
  constructor() {
    this._correlationId = 0;
  }

  static get WorkStationGuidKey() { return _workStationGuidKey; }

  static get WorkStationClientIdKey() { return _workStationClientIdKey; }

  addSmartClinicConnectorEventListeners(conn) {
    conn.addEventListener('GetPatientIdResponse', (e) => handleResponse('callGetPatientId', e.data));
    conn.addEventListener('GetPatientNameResponse', (e) => handleResponse('callGetPatientName', e.data));
    conn.addEventListener('ShowSynopsis', (e) => this.handleEvent('showSynopsis', e.data));
    conn.addEventListener('GetPatientId', (e) => this.handleEvent('getPatientId', e.data));
  }

  async connect(reconnect) {
    if (reconnect && scConnector) {
      scConnector.close();
      scConnector = null;
    }
    if (!scConnector) {
      // get the GUID of this application instance
      const workStationGuid = window.workStationGuid || window.localStorage.getItem(MosaiqApi.WorkStationGuidKey);
      scConnector = await _connect(workStationGuid || '', window.clientType || '');
      this.addSmartClinicConnectorEventListeners(scConnector);
    }
  }

  get isClosed() {
    return scConnector == null || scConnector.readyState === EventSource.CLOSED;
  }

  //#region Responses and Promises

  handleEvent(eventName, data) {
    const args = JSON.parse(data);
    this[eventName](args);
  }

  //#endregion

  //#region Outgoing SSE Requests

  async callGetPatientId(forDesktop) {
    const mqOptions = {
      cache: 'no-store', // *default, no-cache, reload, force-cache, only-if-cached
      credentials: 'same-origin'
    };
    const args = {
      eventId: (this._correlationId += 1),
      recipient: forDesktop ? this.smartClinicClientId : this.mosaiqClientId,
      correlation: {
        sender: this.browserClientId,
        id: this._correlationId
      }
    };
    const callKey = `callGetPatientId:${args.correlation.id}`;

    return deferredPromise(messageFetch.postJson(`GetPatientId`, null, args, mqOptions), callKey);
  }

  async callGetPatientName() {
    const mqOptions = {
      cache: 'no-store', // *default, no-cache, reload, force-cache, only-if-cached
      credentials: 'same-origin'
    };
    const args = {
      eventId: (this._correlationId += 1),
      recipient: this.mosaiqClientId,
      correlation: {
        sender: this.browserClientId,
        id: this._correlationId
      }
    };
    const callKey = `callGetPatientName:${args.correlation.id}`;

    return deferredPromise(messageFetch.postJson(`GetPatientName`, null, args, mqOptions), callKey);
  }

  async voidCall(requestName, requestMessage, patientId = 0) {
    const mqOptions = {
      cache: 'no-store', // *default, no-cache, reload, force-cache, only-if-cached
      credentials: 'same-origin'
    };
    const args = {
      eventId: (this._correlationId += 1),
      recipient: this.mosaiqClientId,
      correlation: {
        sender: this.browserClientId,
        id: this._correlationId
      },
      payload: {
        message: requestMessage || null,
        patientId
      }
    };

    const mqPromise = messageFetch.postJson(requestName, null, args, mqOptions)
      .then((success) => {
        if (success)
          Promise.resolve(true);
        else
          Promise.reject(window.globalStrings.Interop_CouldNotContactMosaiq);
      });

    await mqPromise;
  }

  //#endregion

  //#region Incoming Requests

  // response message for incoming call
  _getPatientIdResponse(patientId, recipientId, correlationId) {
    const mqOptions = {
      cache: 'no-store', // *default, no-cache, reload, force-cache, only-if-cached
      credentials: 'same-origin'
    };
    const args = {
      eventId: (this._correlationId += 1),
      recipient: recipientId,
      correlation: {
        sender: this.browserClientId,
        id: correlationId
      },
      payload: {
        patientId
      }
    };

    // we check this way, because the SmartClinic recipient id could be a GUID
    return messageFetch.postJson('getPatientIdResponse', null, args, mqOptions)
      .then((success) => (
        success ? Promise.resolve(true) : Promise.reject(window.globalStrings.Interop_CouldNotContactMosaiq)
      ));
  }

  getPatientId(args) {
    const patientId = window.sessionInfo.patientId;
    const recipientId = args.correlation.sender;
    const correlationId = args.correlation.id;
    return this._getPatientIdResponse(patientId, recipientId, correlationId);
  }

  //#endregion
}

// eslint-disable-next-line import/prefer-default-export
export const messageHubApi = new MessageHubApi();
