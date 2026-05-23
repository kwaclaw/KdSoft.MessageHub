import { MessageHubClient, HubClientOptions } from './messageHubClient.js';

const sleep = ms => new Promise(r => setTimeout(r, ms));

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
const defaultTimeout = 10000;
const subscriptions = new Map();

function parseReceivedMessage(receivedMsg) {
  let msg;
  if (receivedMsg != null && (typeof receivedMsg === 'object') || Array.isArray(receivedMsg)) {
    msg = JSON.stringify(receivedMsg);
  } else {
    msg = receivedMsg != null ? receivedMsg.toString() : '';
  }
  return msg;
}

function startSubscription(normalizedTopic) {
  if (subscriptions.has(normalizedTopic)) {
    return null;
  }

  const randomName = Math.random().toString(36).substring(2, 10);
  const options = new DemoOptions(randomName, baseUrl, defaultTimeout);
  const hubClient = new MessageHubClient(normalizedTopic, options);
  subscriptions.set(normalizedTopic, hubClient);

  hubClient.addEventListener('message-received', e => {
    const tabContentId = `tab-content-${e.detail.hubclient.topic}`;
    const span = document.getElementById(tabContentId).querySelector('#response');
    const spanText = parseReceivedMessage(e.detail.message);
    span.append(`[${new Date().toLocaleString()}] Received message on subtopic '${e.detail.subtopic ?? ''}': ${spanText}\n`)
  });
   
  const lastEventId = globalThis.localStorage.getItem(lastEventIdStorageBaseKey + randomName);
  const startPromise = hubClient.start(lastEventId);
  return startPromise.then(eventId => {
    globalThis.localStorage.setItem(lastEventIdStorageBaseKey + randomName, eventId);
    return eventId;
  });
}

const subscribeBtn = document.getElementById('subscribe-btn');
const subscribeTxt = document.getElementById('subscribe-txt');
const tabHeaders = document.querySelector('ul.nav');
const tabHeaderTemplate = document.getElementById('tab-header-template');
const tabContents = document.querySelector('div.tab-content');
const tabContentTemplate = document.getElementById('tab-content-template');

function addTab(normalizedTopic) {
  const tabContentId = `tab-content-${normalizedTopic}`;
  const tabHeaderId = `tab-header-${normalizedTopic}`;

  const clonedContent = tabContentTemplate.content.cloneNode(true);
  clonedContent.firstElementChild.id = tabContentId;

  clonedContent.querySelector('.oneway.send-btn').addEventListener('click', async () => {
    try {
      const tabPane = document.getElementById(tabContentId);
      const hubClient = subscriptions.get(normalizedTopic);
      if (hubClient) {
        const input = tabPane.querySelector('input.oneway');
        await hubClient.voidCall('', input.value);
      }
    } catch (err) {
      console.error(err);
    }
  });

  clonedContent.querySelector('.twoway.send-btn').addEventListener('click', async () => {
    try {
      const hubClient = subscriptions.get(normalizedTopic);
      if (hubClient) {
        const tabPane = document.getElementById(tabContentId);
        const input = tabPane.querySelector('input.twoway');
        const [subtopic, msg] = input.value.split('/');
        const response = await hubClient.returnCall(subtopic, msg);
        const spanText = parseReceivedMessage(response);
        const span = tabPane.querySelector('#response');
        span.append(`[${new Date().toLocaleString()}] Received response on subtopic '${subtopic}': ${spanText}\n`);
      }
    } catch (err) {
      console.error(err);
    }
  });

  clonedContent.querySelector('.response.register-btn').addEventListener('click', async () => {
    try {''
      const hubClient = subscriptions.get(normalizedTopic);
      if (hubClient) {
        const tabPane = document.getElementById(tabContentId);
        const input = tabPane.querySelector('input.response');
        const [subtopic, response] = input.value.split('/');
        await hubClient.registerApi(subtopic, async receivedMsg => {
          const tabPane = document.getElementById(tabContentId);
          const span = tabPane.querySelector('#response');
          span.append(`[${new Date().toLocaleString()}] Received two-way call on subtopic '${subtopic}': ${receivedMsg}\n`);
          await sleep(100);
          return response;
        });
      }
    } catch (err) {
      console.error(err);
    }
  });
  tabContents.appendChild(clonedContent);

  const clonedHeader = tabHeaderTemplate.content.cloneNode(true);
  clonedHeader.firstElementChild.id = tabHeaderId

  const tabText = clonedHeader.querySelector('span.btn-text');
  tabText.textContent = subscribeTxt.value;

  tabText.addEventListener('click', () => {
    for (const child of tabHeaders.children) {
      if (child.id === tabHeaderId) {
        child.classList.add('active');
        child.classList.add('show');
      } else {
        child.classList.remove('active');
        child.classList.remove('show');
      }
    };

    for (const child of tabContents.children) {
      if (child.id === tabContentId) {
        child.classList.add('active');
        child.classList.add('show');
      } else {
        child.classList.remove('active');
        child.classList.remove('show');
      }
    };
  });

  const tabCloseBtn = clonedHeader.querySelector('span.btn-close');
  tabCloseBtn.addEventListener('click', () => {
    const hubClient = subscriptions.get(normalizedTopic);
    const deleted = subscriptions.delete(normalizedTopic);
    if (deleted) {
      hubClient.close();
      renderTabs();
    }
  });

  clonedHeader.firstElementChild.classList.add('active');
  clonedHeader.firstElementChild.classList.add('show');

  tabHeaders.appendChild(clonedHeader);
}

function renderTabs(activeTopic) {
  const tabHeadersToRemove = [];
  const clonedSubs = new Map(subscriptions);

  if (!activeTopic) {
    activeTopic = clonedSubs.keys().next().value;
  }

  for (const child of tabHeaders.children) {
    const keyTopic = child.id.substring(11);
    if (clonedSubs.delete(keyTopic)) {
      if (activeTopic === keyTopic) {
        child.classList.add('active');
        child.classList.add('show');
      } else {
        child.classList.remove('active');
        child.classList.remove('show');
      }
    } else {
      tabHeadersToRemove.push(child);
    }
  }
  for (const th of tabHeadersToRemove) {
    th.remove();

    const keyTopic = th.id.substring(11);
    const tcId = `tab-content-${keyTopic}`;
    const tabContent = document.getElementById(tcId);
    if (tabContent) {
      tabContent.remove();
    }
  }

  for (const sub of clonedSubs.entries()) {
    addTab(sub[0]);
  }

  for (const child of tabHeaders.children) {
    const keyTopic = child.id.substring(11);

    const tcId = `tab-content-${keyTopic}`;
    const tabContent = document.getElementById(tcId);
    if (tabContent) {
      if (activeTopic === keyTopic) {
        tabContent.classList.add('active');
        tabContent.classList.add('show');
      } else {
        tabContent.classList.remove('active');
        tabContent.classList.remove('show');
      }
    }
  }
}

function handleSubscribeEvent(topic) {
  try {
    if (!topic) return;
    const normalizedTopic = topic.toLowerCase().replace(/\/+$/, '');

    const started = startSubscription(normalizedTopic);
    if (started) {
      renderTabs(normalizedTopic);
    }
    started.then(lastEventId => {
      console.log(`Last event id for ${normalizedTopic}: ${lastEventId}`);
    }).catch(err => {
      console.error(err);
    });
  } catch (err) {
    console.error(err);
  }
}

subscribeBtn.addEventListener('click', () => {
  handleSubscribeEvent(subscribeTxt.value);
});

subscribeTxt.addEventListener('keypress', () => {
  if (event.key === 'Enter') {
    // Cancel the default action, if needed
    event.preventDefault();
    handleSubscribeEvent(subscribeTxt.value);
  }
});
