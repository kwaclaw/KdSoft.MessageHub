/* eslint-disable no-console */
/* global strFormat */

const timeoutMs = 8000;
const resolverMap = new Map();
const subscribeAction = 'Subscribe';
const sendAction = 'Send';
const postAction = 'Post';
const stringTimedOutAfterMSecs = window.globalStrings?.TimedOutAfterMSecs || `Timed out after ${0} milliseconds.`;
const stringCouldNotContact = window.globalStrings?.CouldNotContact || `Could not make contact.`;

//#region Responses and Promises

function deferredPromise(callPromise, callKey) {
  let id;
  const executor = (resolve, reject) => {
    resolverMap.set(callKey, resolve);
    id = setTimeout(() => {
      clearTimeout(id);
      resolverMap.delete(callKey);
      reject(strFormat(stringTimedOutAfterMSecs, timeoutMs));
    }, timeoutMs);
  };
  const deferred = new Promise(executor);
  return callPromise.then((success) => {
    if (success) {
      return deferred;
    } else {
      clearTimeout(id);
      return Promise.reject(stringCouldNotContact);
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

let topicConnector = null;

function _connect(url, topic, options) {
  const connectPromise = new Promise((resolve, reject) => {
    console.log(`Topic connector starting: ${topic}`);

    let eventSource;
    try {
      var msgUrl = new URL(`${subscribeAction}/${topic}`, url || window.location.origin);
      const subscriberId = options.getSubscriberId();
      if (subscriberId)
        msgUrl.searchParams.set('subscriberId', subscriberId);
      eventSource = new EventSource(msgUrl, { withCredentials: true });
    } catch (error) {
      reject(error);
      return;
    }

    eventSource.onopen = () => {
      console.log(`Topic connector open. : ${topic}`);
    };

    eventSource.onerror = () => {
      isLocal = false;
      console.log(`Topic connector error: ${topic}`);
      const event = new CustomEvent('topic-connector-error', {
        bubbles: true,
        composed: true,
        detail: { topic: topic }
      });
      window.dispatchEvent(event);
    };

    function doClose() {
      topicConnector = null;
      eventSource.close();
      const event = new CustomEvent('topic-connector-closed', {
        bubbles: true,
        composed: true,
        detail: { topic: topic }
      });
      window.dispatchEvent(event);
    }

    eventSource.addEventListener('##close', () => {
      doClose();
      console.log(`Topic connector closed: ${topic}`);
    });

    // we will only wait timeoutMs milliseconds for getting the '##setSubscriberId' message
    const id = setTimeout(() => {
      window.clearTimeout(id);
      reject(strFormat(stringTimedOutAfterMSecs, timeoutMs));
      const event = new CustomEvent('topic-connector-error', {
        bubbles: true,
        composed: true,
        detail: { topic: topic }
      });
      window.dispatchEvent(event);
    }, timeoutMs);

    eventSource.addEventListener('##setSubscriberId', (event) => {
      window.clearTimeout(id);

      const msgParts = event.data.split('\n');
      const subscriberId = msgParts[0];
      const subscriptionTimeoutMSecs = msgParts[1] || 0;

      options.setSubscriberId(subscriberId);

      let subscriptionTimer;
      if (!subscriptionTimer) {
        subscriptionTimer = window.setTimeout(() => {
          doClose();
          console.log(`Topic connector timed out: ${topic}`);
        }, subscriptionTimeoutMSecs);
      }

      resolve(eventSource);

      const newEvent = new CustomEvent('topic-connector-active', {
        bubbles: true,
        composed: true,
        detail: { topic: topic }
      });
      window.dispatchEvent(newEvent);

      console.log(`Topic connector subscriber id: ${subscriberId}`);
    });
  });

  return connectPromise;
}

export class ConnectorOptions {
  constructor(storageKey) {
    this.storageKey = storageKey || 'messageHubSubscriberId';
  }

  getSubscriberId() {
    return globalThis.localStorage.getItem(this.storageKey) || null;
  }

  setSubscriberId(subscriberId) {
    globalThis.localStorage.setItem(this.storageKey, subscriberId);
  }
}

export class MessageHubApi {
  constructor(url, topic, options) {
    this._correlationId = 0;
    this._url = url;
    this._topic = topic;
    this._options = options || new ConnectorOptions();
  }

  addConnectorEventListeners(conn) {
    conn.addEventListener('GetPatientIdResponse', (e) => handleResponse('callGetPatientId', e.data));
    conn.addEventListener('GetPatientNameResponse', (e) => handleResponse('callGetPatientName', e.data));
    conn.addEventListener('ShowSynopsis', (e) => this.handleEvent('showSynopsis', e.data));
    conn.addEventListener('GetPatientId', (e) => this.handleEvent('getPatientId', e.data));
  }

  async connect(reconnect) {
    if (reconnect && topicConnector) {
      topicConnector.close();
      topicConnector = null;
    }
    if (!topicConnector) {
      topicConnector = await _connect(this._url, this._topic, this._options);
      this.addConnectorEventListeners(topicConnector);
    }
  }

  get isClosed() {
    return topicConnector == null || topicConnector.readyState === EventSource.CLOSED;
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

  async voidCall(subtopic, requestMessage, recipient, post) {
    const args = {
      correlation: {
        sender: this._options.getSubscriberId() || '',
        id: `${this._correlationId}`
      },
      payload: requestMessage || null,
    };
    const callOptions = {
      method: 'POST',
      cache: 'no-store', // *default, no-cache, reload, force-cache, only-if-cached
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(args)
    };

    const action = post ? postAction : sendAction;
    const callTopic = subtopic ? `${this._topic}/${subtopic}` : this._topic;
    var callUrl = new URL(`${action}/${callTopic}`, this._url || window.location.origin);
    if (recipient) {
      callUrl.searchParams.set('subscriberId', recipient);
    }
    const callPromise = fetch(callUrl, callOptions)
      .then((response) => {
        if (response.ok)
          return Promise.resolve(true);
        else
          Promise.reject(stringCouldNotContact);
      });

    await callPromise;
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
//export const messageHubApi = new MessageHubApi();
