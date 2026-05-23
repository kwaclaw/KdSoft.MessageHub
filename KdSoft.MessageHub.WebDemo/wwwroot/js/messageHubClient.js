import { createEventSource, CLOSED, CONNECTING, OPEN } from 'eventsource-client';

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
  const event = new CustomEvent('topic-listener-closed', {
    bubbles: true,
    composed: true,
    detail: { topic }
  });
  window.dispatchEvent(event);
}

export class HubClientOptions {
  #baseUrl;
  #responseTimeout;

  // make sure the storage key is unique for each instance of messageHubClient
  constructor(baseUrl, responseTimeout) {
    this.#baseUrl = baseUrl;
    this.#responseTimeout = responseTimeout;
  }

  get baseUrl() {
    return this.#baseUrl;
  }

  get responseTimeout() {
    return this.#responseTimeout;
  }

  get subscriberId() {
    return null;
  }
  set subscriberId(value) { }
}

export class MessageHubClient {
  //#region Private

  // private members must be declared before use in the code, otherwise they are not accessible(even with this.#fieldName)

  #correlationId;
  #topic;
  #options;
  #topicListener;
  #subscriptionTimeout;
  #resolverMap;
  #requestHandlerMap;
  #handleEvent;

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
      //callUrl.searchParams.set('recipientId', recipient);
      callOptions.headers['X-Recipient-Id'] = recipient;
    }
    return fetch(callUrl, callOptions);
  }

  // use this.#handleEvent field instead so this is bound correctly
  async #handleEvent__(sse) {
    const msg = JSON.parse(sse.data);
    const correlationId = msg?.correlation?.id || null;
    const sender = msg?.correlation?.sender || null;
    if (correlationId ^ sender) {
      console.error(`Invalid correlation data for '${sse.event}':`, correlationId, sender);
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

    const method = this.#requestHandlerMap.get(sse.event);
    if (method) {
      let result;
      try {
        result = await method(msg?.payload);
      } catch (error) {
        console.error(`Error executing request method '${sse.event}', it must not throw exceptions.`, error);
        return;
      }

      // check if the caller expects a return message/confirmation;
      // we assume this is the case when a non-empty correlation id is set
      if (correlationId) {
        this.#makeCall(sse.event, result, sender, correlationId)
          .then(response => {
            if (!response.ok)
              console.error(`Error handling request event '${sse.event}':`, _stringCouldNotContact);
          })
          .catch(error => {
            console.error(`Error handling request event '${sse.event}':`, error);
          });
      }

      return;
    }

    // no registered method for the event, so we call the generic handler,
    // which will dispatch a 'topic-message' event for the application to handle
    this.message(sse.event, msg?.payload);
  }

  async #readEvents(eventSource, resolve, reject) {
    // we will only wait timeoutMs milliseconds for getting the '##setSubscriberId' message
    const timerId = setTimeout(() => {
      window.clearTimeout(timerId);
      reject(new Error(strFormat(_stringTimedOutAfterMSecs, _timeoutMs)));
      const event = new CustomEvent('topic-listener-timeout', {
        bubbles: true,
        composed: true,
        detail: { topic: this.topic }
      });
      window.dispatchEvent(event);
    }, _timeoutMs);

    let lastEventId = null;

    try {
      for await (const { data, event, id } of eventSource) {
        lastEventId = id;

        switch (event) {
          case '##close':
            doClose(eventSource, this.topic);
            console.log(`Topic listener closed: ${this.topic}`);
            break;

          case '##setSubscriberId':
            {
              window.clearTimeout(timerId);

              const msgParts = data.split('\n');
              const subscriberId = msgParts[0];
              // mostly for informational purposes
              const subscriptionTimeoutMSecs = msgParts[1] || 0;

              this.#options.subscriberId = subscriberId;
              this.#subscriptionTimeout = subscriptionTimeoutMSecs;

              const newEvent = new CustomEvent('topic-listener-active', {
                bubbles: true,
                composed: true,
                detail: { topic: this.topic }
              });
              window.dispatchEvent(newEvent);

              console.log(`Topic listener received subscriber id: ${subscriberId}`);
            }
            break;

          default:
            try {
              await this.#handleEvent({ data, event, id });
            } catch (error) {
              console.error(`Error handling event '${event}' with id '${id}':`, error);
            }
            break;
        }
      }
    } catch (error) {
      console.error(`Error reading events for topic '${this.topic}':`, error);
    }
    finally {
      // the read loop ended, so we consider the topic listener closed
      doClose(eventSource, this.topic);
      resolve(lastEventId);
    }
  }

  #start(lastEventId) {
    const runPromise = new Promise((resolve, reject) => {
      console.log(`Topic listener starting: ${this.topic}`);

      const options = {
        headers: {},
        onConnect: () => {
          console.log(`Topic listener connected. : ${this.topic}`);
        },
        onDisconnect: () => {
          console.log(`Topic listener disconnected. : ${this.topic}`);
        },
      };

      let eventSource;
      try {
        var msgUrl = new URL(`${_subscribeAction}/${this.topic}`, this.baseUrl || window.location.origin);
        const subscriberId = this.subscriberId;
        if (subscriberId) {
          // Pass subscriberId in header instead of this: msgUrl.searchParams.set('subscriberId', subscriberId);
          options.headers['X-Subscriber-Id'] = subscriberId;
        }
        if (lastEventId) {
          options.headers['Last-Event-ID'] = lastEventId;
        }
        options.url = msgUrl;
        eventSource = createEventSource(options);
      } catch (error) {
        reject(error);
        return;
      }

      this.#topicListener = eventSource;
      this.#readEvents(eventSource, resolve, reject).finally(() => {
        console.log(`Topic listener closed. : ${this.topic}`);
      });
    });

    return runPromise;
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

  #validateOptions(options) {
    if (options instanceof HubClientOptions) {
      return options;
    }
    throw new Error('Invalid options, expected an instance of HubClientOptions.');
  }

  //#endregion

  constructor(topic, options) {
    this.#correlationId = 0;
    this.#topic = topic;
    this.#options = this.#validateOptions(options);
    this.#topicListener = null;
    this.#resolverMap = new Map();
    this.#requestHandlerMap = new Map();
    this.#handleEvent = this.#handleEvent__.bind(this);
  }

  async start(reconnect) {
    if (reconnect) {
      close();
    }
    return this.#start();
  }

  get isClosed() {
    return this.#topicListener == null || this.#topicListener.readyState === CLOSED;
  }

  close() {
    if (this.#topicListener) {
      doClose(this.#topicListener, this.topic);
      this.#topicListener = null;
    }
  }

  get topic() {
    return this.#topic;
  }

  get subscriberId() {
    return this.#options.subscriberId;
  }

  get baseUrl() {
    return this.#options.baseUrl;
  }

  get subscriptionTimeout() {
    return this.#subscriptionTimeout;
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
    const correlationId = `${this.subscriberId}:${this.#correlationId += 1}`;
    const callPromise = this.#makeCall(subtopic, requestMessage, recipient, correlationId, post);
    const result = await this.#deferredPromise(callPromise, correlationId);
    return result;
  }

  //#endregion

  //#region Incoming Requests

  message(subtopic, msg) {
    const event = new CustomEvent('topic-message', {
      bubbles: true,
      composed: true,
      detail: { hubclient: this, subtopic, message: msg }
    });
    window.dispatchEvent(event);
  }

  // The method must not throw exceptions, that is, it must handle its own exceptions.
  // The return value must be serializable as JSON, both in the case of success or failure.
  // It is the caller's responsibility to understand from the result if an error occurred.
  registerApi(methodName, method) {
    methodName = methodName?.trim() ?? '';
    if (this.#requestHandlerMap.has(methodName)) {
      return false;
    }
    // make sure exactly one event source listener is registered for the subtopic
    this.#requestHandlerMap.set(methodName, method);
    return true;
  }

  unregisterApi(methodName) {
    methodName = methodName?.trim() ?? '';
    return this.#requestHandlerMap.delete(methodName);
  }

  getApis() {
    return this.#requestHandlerMap[Symbol.iterator]();
  }

  hasApi(methodName) {
    methodName = methodName?.trim() ?? '';
    return this.#requestHandlerMap.has(methodName);
  }

  clearApis() {
    this.#requestHandlerMap.clear();
  }

  //#endregion
}
