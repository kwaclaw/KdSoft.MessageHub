/* eslint-disable no-console */

import { strFormat } from './utils.js';

const timeoutMs = 8000;
const resolverMap = new Map();
const subscribeAction = 'Subscribe';
const sendAction = 'Send';
const postAction = 'Post';
const stringTimedOutAfterMSecs = window.globalStrings?.TimedOutAfterMSecs || `Timed out after {0} milliseconds.`;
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
  return callPromise.then((response) => {
    if (response.ok) {
      return deferred;
    } else {
      clearTimeout(id);
      return Promise.reject(stringCouldNotContact);
    }
  });
}

function handleResponse(callKey, msg) {
  const resolve = resolverMap.get(callKey);
  if (resolve) {
    resolverMap.delete(callKey);
    resolve(msg.payload);
    return true;
  }
  return false;
}

//#endregion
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
      console.log(`Topic connector error: ${topic}`);
      const event = new CustomEvent('topic-connector-error', {
        bubbles: true,
        composed: true,
        detail: { topic: topic }
      });
      window.dispatchEvent(event);
    };

    function doClose() {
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

async function makeCall(instance, subtopic, requestMessage, recipient, correlationId, post) {
  const args = {
    correlation: {
      sender: instance._options.getSubscriberId() || '',
      id: `${correlationId}`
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
  const callTopic = subtopic ? `${instance._topic}/${subtopic}` : instance._topic;
  var callUrl = new URL(`${action}/${callTopic}`, instance._url || window.location.origin);
  if (recipient) {
    callUrl.searchParams.set('subscriberId', recipient);
  }
  return fetch(callUrl, callOptions);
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
    this._topicConnector = null;
  }

  async connect(reconnect) {
    if (reconnect && this._topicConnector) {
      this._topicConnector.close();
      this._topicConnector = null;
    }
    if (!this._topicConnector) {
      this._topicConnector = await _connect(this._url, this._topic, this._options);
      this._topicConnector.onmessage = (e) => this.handleEvent(e.type, e.data)
    }
  }

  get isClosed() {
    return topicConnector == null || topicConnector.readyState === EventSource.CLOSED;
  }

  //#region Responses and Promises

  handleEvent(eventName, data) {
    try {
      const msg = JSON.parse(data);
      let isResponse = false;
      if (msg && msg.correlation?.id) {
        const callKey = `${eventName}:${msg.correlation.id}`;
        if (handleResponse(callKey, msg)) {
          isResponse = true;
        } else if (msg.correlation.sender == this._options.getSubscriberId()) {
          console.log(`Message to self`);
        } else {
          console.log(`Not a response '${eventName}':${msg.correlation.id}`);
        }
      }
      if (isResponse) {
        return;
      }
      const func = this[eventName];
      if (func != null) {
        func.call(this, msg);
      }
    } catch (error) {
      console.error(`Error handling event '${eventName}':`, error);
    }
  }

  //#endregion

  //#region Outgoing SSE Requests

  voidCall(subtopic, requestMessage, recipient, post) {
    const correlationId = this._correlationId += 1;
    const callPromise = makeCall(this, subtopic, requestMessage, recipient, correlationId, post)
      .then((response) => {
        if (response.ok)
          return Promise.resolve(true);
        else
          Promise.reject(stringCouldNotContact);
      });

    return callPromise;
  }

  async returnCall(subtopic, requestMessage, recipient, post) {
    const correlationId = this._correlationId += 1;
    const handler = (e) => this.handleEvent(e.type, e.data);
    this._topicConnector.addEventListener(subtopic, handler);
    try {
      const callPromise = makeCall(this, subtopic, requestMessage, recipient, correlationId, post);
      const callKey = `${subtopic}:${correlationId}`;
      const result = await deferredPromise(callPromise, callKey);
      return result;
    } finally {
      this._topicConnector.removeEventListener(subtopic, handler);
    }
  }

  //#endregion

  //#region Incoming Requests

  message(msg) {
    console.log(JSON.stringify(msg));
    const event = new CustomEvent('topic-message', {
      bubbles: true,
      composed: true,
      detail: { topic: this._topic, message: msg }
    });
    window.dispatchEvent(event);
  }

  //#endregion
}

// eslint-disable-next-line import/prefer-default-export
//export const messageHubApi = new MessageHubApi();
