import { MessageHubApi, ConnectorOptions } from './messageHubApi.js';

const messageHubApi = new MessageHubApi(window.location.origin + '/Message/', 'sports/winter/');
await messageHubApi.connect();

const voidBtn = document.getElementById('oneway');
voidBtn.addEventListener('click', async () => {
  try {
    await messageHubApi.voidCall('', { One: 'Hello From the Web', Two: 'Haha' });
  } catch (err) {
    console.error(err);
  }
});

const returnBtn = document.getElementById('twoway');
returnBtn.addEventListener('click', async () => {
  try {
    const result = await messageHubApi.returnCall('book', 'Book a ticket');
    const resultJson = JSON.stringify(result);
    const span = document.getElementById('response');
    span.append(`book: ${resultJson}\n`);
  } catch (err) {
    console.error(err);
  }
});

window.addEventListener('topic-message', (e) => {
  const span = document.getElementById('response');
  span.append(`${e.detail.topic}: ${e.detail.message}\n`);
});

function reply(payload) {
  return `Answer to ${payload}`;
}

messageHubApi.registerApi('question', reply);