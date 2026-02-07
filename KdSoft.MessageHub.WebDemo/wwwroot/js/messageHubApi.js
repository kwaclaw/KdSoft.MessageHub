/* eslint-disable no-console */

import { strFormat } from './utils.js';

const _timeoutMs = 8000;
const _subscribeAction = 'Subscribe';
const _sendAction = 'Send';
const _postAction = 'Post';
const _stringTimedOutAfterMSecs = window.globalStrings?.TimedOutAfterMSecs || `Timed out after {0} milliseconds.`;
const _stringCouldNotContact = window.globalStrings?.CouldNotContact || `Could not make contact.`;

const _resolverMap = new WeakMap();
const _apiEventHandlers = new WeakMap();

//#region Responses and Promises

function _deferredPromise(instance, callPromise, callKey) {
  let id;
  const resolverMap = _resolverMap.get(instance);
  const executor = (resolve, reject) => {
    resolverMap.set(callKey, resolve);
    id = setTimeout(() => {
      clearTimeout(id);
      resolverMap.delete(callKey);
      reject(strFormat(_stringTimedOutAfterMSecs, _timeoutMs));
    }, _timeoutMs);
  };
  const deferred = new Promise(executor);
  return callPromise.then((response) => {
    if (response.ok) {
      return deferred;
    } else {
      clearTimeout(id);
      return Promise.reject(_stringCouldNotContact);
    }
  });
}

function _handleResponse(instance, callKey, msg) {
  const resolverMap = _resolverMap.get(instance);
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
      var msgUrl = new URL(`${_subscribeAction}/${topic}`, url || window.location.origin);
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
      reject(strFormat(_stringTimedOutAfterMSecs, _timeoutMs));
      const event = new CustomEvent('topic-connector-error', {
        bubbles: true,
        composed: true,
        detail: { topic: topic }
      });
      window.dispatchEvent(event);
    }, _timeoutMs);

    eventSource.addEventListener('##setSubscriberId', (event) => {
      window.clearTimeout(id);

      const msgParts = event.data.split('\n');
      const subscriberId = msgParts[0];
      // mostly for informational purposes
      const subscriptionTimeoutMSecs = msgParts[1] || 0;

      options.setSubscriberId(subscriberId);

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

async function _makeCall(instance, subtopic, requestMessage, recipient, correlationId, post) {
  const args = {
    correlation: {
      sender: instance.subscriberId || '',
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

  const action = post ? _postAction : _sendAction;
  const callTopic = subtopic ? `${instance.topic}/${subtopic}` : instance.topic;
  var callUrl = new URL(`${action}/${callTopic}`, instance.url || window.location.origin);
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
  #correlationId;
  #url;
  #topic;
  #options;
  #topicConnector;

  constructor(url, topic, options) {
    this.#correlationId = 0;
    this.#url = url;
    this.#topic = topic;
    this.#options = options || new ConnectorOptions();
    this.#topicConnector = null;
    _resolverMap.set(this, new Map());
    _apiEventHandlers.set(this, new Map());
  }

  async connect(reconnect) {
    if (reconnect && this.#topicConnector) {
      this.#topicConnector.close();
      this.#topicConnector = null;
    }
    if (!this.#topicConnector) {
      this.#topicConnector = await _connect(this.#url, this.#topic, this.#options);
      this.#topicConnector.onmessage = (e) => this.#handleRequestEvent(e, this.message.bind(this));
    }
  }

  get isClosed() {
    return this.#topicConnector == null || this.#topicConnector.readyState === EventSource.CLOSED;
  }

  get subscriberId() {
    return this.#options.getSubscriberId();
  }

  get topic() {
    return this.#topic;
  }

  get url() {
    return this.#url;
  }

  //#region Handlint Responses and Requests

  #handleResponseEvent(event) {
    try {
      const msg = JSON.parse(event.data);
      const correlationId = msg?.correlation?.id || null;
      const recipient = msg?.correlation?.recipient || null;
      if (correlationId ^ recipient) {
        console.error(`Invalid response correlation data for '${event.type}':`, correlationId, recipient);
        return;
      }

      if (correlationId) {
        const callKey = `${event.type}:${correlationId}`;
        if (!_handleResponse(this, callKey, msg)) {
          console.log(`Not a response '${event.type}':${correlationId}`);
        } else if (msg.correlation.sender == this.subscriberId) {
          console.log(`Message to self`);
        }
      }
    } catch (error) {
      console.error(`Error handling response event '${event.type}':`, error);
    }
  }

  async #handleRequestEvent(event, method) {
    try {
      const msg = JSON.parse(event.data);
      const correlationId = msg?.correlation?.id || null;
      const sender = msg?.correlation?.sender || null;
      if (correlationId ^ sender) {
        console.error(`Invalid request correlation data for '${event.type}':`, correlationId, sender);
        return;
      }

      let result;
      try {
        result = await method(msg?.payload);
      } catch (error) {
        console.error(`Error executing request method '${event.type}'. Must not throw exceptions.`, msg?.payload);
        return;
      }

      // check if the caller expects a return message/confirmation
      if (correlationId) {
        // create response from result
        const callPromise = _makeCall(this, event.type, result, sender, correlationId)
          .then((response) => {
            if (!response.ok)
              console.error(`Error handling request event '${event.type}':`, _stringCouldNotContact);
          })
          .catch((error) => {
            console.error(`Error handling request event '${event.type}':`, error);
          });
      }
    } catch (error) {
      console.error(`Error handling request event '${event.type}':`, error);
    }
  }

  //#endregion

  //#region Outgoing SSE Requests

  voidCall(subtopic, requestMessage, recipient, post) {
    const correlationId = `${this.subscriberId}:${this.#correlationId += 1}`;
    const callPromise = _makeCall(this, subtopic, requestMessage, recipient, correlationId, post)
      .then((response) => {
        if (response.ok)
          return Promise.resolve(true);
        else
          Promise.reject(_stringCouldNotContact);
      });

    return callPromise;
  }

  async returnCall(subtopic, requestMessage, recipient, post) {
    const correlationId = `${this.subscriberId}:${this.#correlationId += 1}`;
    const handler = (e) => this.#handleResponseEvent(e);
    this.#topicConnector.addEventListener(subtopic, handler);
    try {
      const callPromise = _makeCall(this, subtopic, requestMessage, recipient, correlationId, post);
      const callKey = `${subtopic}:${correlationId}`;
      const result = await _deferredPromise(this, callPromise, callKey);
      return result;
    } finally {
      this.#topicConnector.removeEventListener(subtopic, handler);
    }
  }

  //#endregion

  //#region Incoming Requests

  message(msg) {
    console.log(JSON.stringify(msg));
    const event = new CustomEvent('topic-message', {
      bubbles: true,
      composed: true,
      detail: { topic: this.#topic, message: msg }
    });
    window.dispatchEvent(event);
  }

  // The method must not throw exceptions, that is, it must handle its own exceptions.
  // The return value must be serializable as JSON, both in the case of success or failure.
  // It is the caller's responsibility to understand from the result if an error occurred.
  registerApi(methodName, method) {
    const apiEventHandlers = _apiEventHandlers.get(this);
    const handler = (e) => this.#handleRequestEvent(e, method);
    apiEventHandlers.set(methodName, handler);
    this.#topicConnector.addEventListener(methodName, handler);
  }

  unregisterApi(methodName) {
    const apiEventHandlers = _apiEventHandlers.get(this);
    const handler = apiEventHandlers.get(methodName);
    if (apiEventHandlers.delete(methodName)) {
      this.#topicConnector.removeEventListener(methodName, handler);
    }
  }

  //#endregion
}

// eslint-disable-next-line import/prefer-default-export
//export const messageHubApi = new MessageHubApi();
