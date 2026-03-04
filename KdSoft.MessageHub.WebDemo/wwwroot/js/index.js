import { MessageHubClient, HubClientOptions } from './messageHubClient.js';

class DemoOptions extends HubClientOptions {
  #name;

  #getStorageKey(property) {
    return `messageHub-${this.#name}:${property}`;
  }

  constructor(name, baseUrl, responseTimeout) {
    super(baseUrl, responseTimeout);
    this.#name = name;
  }

  get name() {
    return this.#name;
  }

  get subscriberId() {
    return globalThis.localStorage.getItem(this.#getStorageKey('subscriberId')) || null;
  }

  set subscriberId(subscriberId) {
    globalThis.localStorage.setItem(this.#getStorageKey('subscriberId'), subscriberId);
  }
}

const baseUrl = window.location.origin + '/Message/';
const lastEventIdStorageBaseKey = 'messageHub-lastEventId-';

const summerOptions = new DemoOptions('summer', baseUrl, 10000);
const summerHubClient = new MessageHubClient('sports/summer/', summerOptions);

const winterOptions = new DemoOptions('winter', baseUrl, 10000);
const winterHubClient = new MessageHubClient('sports/winter/', winterOptions);

const notificationsOptions = new DemoOptions('notification', baseUrl, 10000); 
const notificationsClient = new MessageHubClient('sports/notification', notificationsOptions);

const voidBtn = document.getElementById('oneway');
voidBtn.addEventListener('click', async () => {
  try {
    await winterHubClient.voidCall('', { One: 'Hello From the Web', Two: 'Haha' });
  } catch (err) {
    console.error(err);
  }
});

const returnBtn = document.getElementById('twoway');
returnBtn.addEventListener('click', async () => {
  try {
    const result = await winterHubClient.returnCall('book', 'Book a ticket');
    const resultJson = JSON.stringify(result);
    const span = document.getElementById('response');
    span.append(`book: ${resultJson}\n`);
  } catch (err) {
    console.error(err);
  }
});

window.addEventListener('topic-message', e => {
  const span = document.getElementById('response');
  const msg = e.detail.message;
  let spanText;
  if (msg != null && (typeof msg === 'object') || Array.isArray(msg)) {
    spanText = JSON.stringify(msg);
  } else {
    spanText = msg != null ? msg.toString() : '';
  }
  span.append(`${e.detail.topic ?? 'unnamed'}: ${spanText}\n`);
});

let lastEventId = globalThis.localStorage.getItem(lastEventIdStorageBaseKey + 'summer');
var summerPromise = summerHubClient.start(lastEventId);

winterHubClient.registerApi('question', payload => {
  return `Answer to ${payload}`;
});
lastEventId = globalThis.localStorage.getItem(lastEventIdStorageBaseKey + 'winter');
var winterPromise = winterHubClient.start(lastEventId);

lastEventId = globalThis.localStorage.getItem(lastEventIdStorageBaseKey + 'notification');
var notificationsPromise = notificationsClient.start(lastEventId);

lastEventId = await summerPromise;
globalThis.localStorage.setItem(lastEventIdStorageBaseKey + 'summer', lastEventId);

lastEventId = await winterPromise;
globalThis.localStorage.setItem(lastEventIdStorageBaseKey + 'winter', lastEventId);

lastEventId = await notificationsPromise;
globalThis.localStorage.setItem(lastEventIdStorageBaseKey + 'notification', lastEventId);


