const _timeoutMs = 8000;
const _subscribeAction = 'Subscribe';
const _sendAction = 'Send';
const _postAction = 'Post';
const _stringTimedOutAfterMSecs = window.globalStrings?.TimedOutAfterMSecs || `Timed out after {0} milliseconds.`;
const _stringCouldNotContact = window.globalStrings?.CouldNotContact || `Could not make contact.`;

// works like string.Format() in C#
export function strFormat(stringToFormat, ...tokens) {
  return stringToFormat.replace(/{(\d+)}/g, (match, number) => (typeof tokens[number] != 'undefined' ? tokens[number] : match));
}

function doClose(eventSource, topic) {
  eventSource.close();
  const event = new CustomEvent('topic-connector-closed', {
    bubbles: true,
    composed: true,
    detail: { topic }
  });
  window.dispatchEvent(event);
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

export class MessageHubClient {
  #correlationId;
  #baseUrl;
  #topic;
  #options;
  #topicConnector;
  #resolverMap;
  #requestHandlerMap;
  #handleEvent;

  constructor(baseUrl, topic, options) {
    this.#correlationId = 0;
    this.#baseUrl = baseUrl;
    this.#topic = topic;
    this.#options = options || new ConnectorOptions();
    this.#topicConnector = null;
    this.#resolverMap = new Map();
    this.#requestHandlerMap = new Map();
    this.#handleEvent = this.#handleEvent__.bind(this);
  }

  //#region private

  #connect() {
    const connectPromise = new Promise((resolve, reject) => {
      console.log(`Topic connector starting: ${this.topic}`);

      let eventSource;
      try {
        var msgUrl = new URL(`${_subscribeAction}/${this.topic}`, this.baseUrl || window.location.origin);
        const subscriberId = this.subscriberId;
        if (subscriberId)
          msgUrl.searchParams.set('subscriberId', subscriberId);
        eventSource = new EventSource(msgUrl, { withCredentials: true });
      } catch (error) {
        reject(error);
        return;
      }

      eventSource.onopen = () => {
        console.log(`Topic connector open. : ${this.topic}`);
      };

      eventSource.onerror = () => {
        console.log(`Topic connector error: ${this.topic}`);
        const event = new CustomEvent('topic-connector-error', {
          bubbles: true,
          composed: true,
          detail: { topic: this.topic }
        });
        window.dispatchEvent(event);
      };

      eventSource.addEventListener('##close', () => {
        doClose(eventSource, this.topic);
        console.log(`Topic connector closed: ${this.topic}`);
      });

      // we will only wait timeoutMs milliseconds for getting the '##setSubscriberId' message
      const id = setTimeout(() => {
        window.clearTimeout(id);
        reject(new Error(strFormat(_stringTimedOutAfterMSecs, _timeoutMs)));
        const event = new CustomEvent('topic-connector-error', {
          bubbles: true,
          composed: true,
          detail: { topic: this.topic }
        });
        window.dispatchEvent(event);
      }, _timeoutMs);

      eventSource.addEventListener('##setSubscriberId', event => {
        window.clearTimeout(id);

        const msgParts = event.data.split('\n');
        const subscriberId = msgParts[0];
        // mostly for informational purposes
        const subscriptionTimeoutMSecs = msgParts[1] || 0;

        this.#options.setSubscriberId(subscriberId);

        resolve(eventSource);

        const newEvent = new CustomEvent('topic-connector-active', {
          bubbles: true,
          composed: true,
          detail: { topic: this.topic }
        });
        window.dispatchEvent(newEvent);

        console.log(`Topic connector subscriber id: ${subscriberId}`);
      });
    });

    return connectPromise;
  }

  #deferredPromise(callPromise, callKey) {
    let id;
    const executor = (resolve, reject) => {
      this.#resolverMap.set(callKey, resolve);
      id = setTimeout(() => {
        clearTimeout(id);
        this.#resolverMap.delete(callKey);
        reject(new Error(strFormat(_stringTimedOutAfterMSecs, _timeoutMs)));
      }, _timeoutMs);
    };
    const deferred = new Promise(executor);
    return callPromise.then(response => {
      if (response.ok) {
        return deferred;
      } else {
        clearTimeout(id);
        return Promise.reject(new Error(_stringCouldNotContact));
      }
    });
  }

  async #makeCall(subtopic, requestMessage, recipient, correlationId, post) {
    const args = {
      correlation: {
        sender: this.subscriberId || '',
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
    const callTopic = subtopic ? `${this.topic}/${subtopic}` : this.topic;
    var callUrl = new URL(`${action}/${callTopic}`, this.baseUrl || window.location.origin);
    if (recipient) {
      callUrl.searchParams.set('subscriberId', recipient);
    }
    return fetch(callUrl, callOptions);
  }

  // use this.#handleEvent field instead so this is bound correctly
  async #handleEvent__(event) {
    const msg = JSON.parse(event.data);
    const correlationId = msg?.correlation?.id || null;
    const sender = msg?.correlation?.sender || null;
    if (correlationId ^ sender) {
      console.error(`Invalid correlation data for '${event.type}':`, correlationId, sender);
      return;
    }

    if (correlationId) {
      const resolve = this.#resolverMap.get(correlationId);
      if (resolve) {
        this.#resolverMap.delete(correlationId);
        resolve(msg?.payload);
        return;
      }
    }

    const method = this.#requestHandlerMap.get(event.type);
    if (method) {
      let result;
      try {
        result = await method(msg?.payload);
      } catch (error) {
        console.error(`Error executing request method '${event.type}', it must not throw exceptions.`, error);
        return;
      }

      // check if the caller expects a return message/confirmation;
      // we assume this is the case when a non-empty correlation id is set
      if (correlationId) {
        const callPromise = this.#makeCall(event.type, result, sender, correlationId)
          .then(response => {
            if (!response.ok)
              console.error(`Error handling request event '${event.type}':`, _stringCouldNotContact);
          })
          .catch(error => {
            console.error(`Error handling request event '${event.type}':`, error);
          });
      }

      return;
    }

    console.log(`No handler for event '${event.type}' with correlation id '${correlationId}'`);
  }

  //#endregion

  async connect(reconnect) {
    if (reconnect && this.#topicConnector) {
      this.#topicConnector.close();
      this.#topicConnector = null;
    }
    if (!this.#topicConnector) {
      this.#topicConnector = await this.#connect();
      this.#requestHandlerMap.set('message', this.message.bind(this));
      this.#topicConnector.onmessage = this.#handleEvent;
    }
  }

  get isClosed() {
    return this.#topicConnector == null || this.#topicConnector.readyState === EventSource.CLOSED;
  }

  close() {
    if (this.#topicConnector) {
      doClose(this.#topicConnector, this.topic);
      this.#topicConnector = null;
    }
  }

  get subscriberId() {
    return this.#options.getSubscriberId();
  }

  get topic() {
    return this.#topic;
  }

  get baseUrl() {
    return this.#baseUrl;
  }

  //#region Outgoing SSE Requests

  voidCall(subtopic, requestMessage, recipient, post) {
    const correlationId = `${this.subscriberId}:${this.#correlationId += 1}`;
    const callPromise = this.#makeCall(subtopic, requestMessage, recipient, correlationId, post)
      .then(response => {
        if (response.ok)
          return Promise.resolve(true);
        else
          return Promise.reject(new Error(_stringCouldNotContact));
      });

    return callPromise;
  }

  async returnCall(subtopic, requestMessage, recipient, post) {
    // make sure exactly one event source listener is registered for the subtopic
    this.#topicConnector.removeEventListener(subtopic, this.#handleEvent);
    this.#topicConnector.addEventListener(subtopic, this.#handleEvent);

    const correlationId = `${this.subscriberId}:${this.#correlationId += 1}`;
    const callPromise = this.#makeCall(subtopic, requestMessage, recipient, correlationId, post);
    const result = await this.#deferredPromise(callPromise, correlationId);
    return result;
  }

  //#endregion

  //#region Incoming Requests

  message(msg) {
    const event = new CustomEvent('topic-message', {
      bubbles: true,
      composed: true,
      detail: { topic: this.topic, message: msg }
    });
    window.dispatchEvent(event);
  }

  // The method must not throw exceptions, that is, it must handle its own exceptions.
  // The return value must be serializable as JSON, both in the case of success or failure.
  // It is the caller's responsibility to understand from the result if an error occurred.
  registerApi(methodName, method) {
    if (this.#requestHandlerMap.has(methodName)) {
      throw new Error(`Method '${methodName}' is already registered.`);
    }
    // make sure exactly one event source listener is registered for the subtopic
    this.#topicConnector.removeEventListener(methodName, this.#handleEvent);
    this.#topicConnector.addEventListener(methodName, this.#handleEvent);
    this.#requestHandlerMap.set(methodName, method);
  }

  unregisterApi(methodName) {
    return this.#requestHandlerMap.delete(methodName);
  }

  //#endregion
}
