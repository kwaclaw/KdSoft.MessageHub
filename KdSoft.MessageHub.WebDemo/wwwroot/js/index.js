import { MessageHubClient } from './messageHubClient.js';

const messageHubClient = new MessageHubClient(window.location.origin + '/Message/', 'sports/winter/');
await messageHubClient.connect();

const voidBtn = document.getElementById('oneway');
voidBtn.addEventListener('click', async () => {
  try {
    await messageHubClient.voidCall('', { One: 'Hello From the Web', Two: 'Haha' });
  } catch (err) {
    console.error(err);
  }
});

const returnBtn = document.getElementById('twoway');
returnBtn.addEventListener('click', async () => {
  try {
    const result = await messageHubClient.returnCall('book', 'Book a ticket');
    const resultJson = JSON.stringify(result);
    const span = document.getElementById('response');
    span.append(`book: ${resultJson}\n`);
  } catch (err) {
    console.error(err);
  }
});

window.addEventListener('topic-message', e => {
  const span = document.getElementById('response');
  span.append(`${e.detail.topic}: ${e.detail.message}\n`);
});

function reply(payload) {
  return `Answer to ${payload}`;
}

messageHubClient.registerApi('question', reply);