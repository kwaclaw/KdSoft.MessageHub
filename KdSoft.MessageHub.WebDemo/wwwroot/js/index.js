import { MessageHubClient } from './messageHubClient.js';

const summerHubClient = new MessageHubClient(window.location.origin + '/Message/', 'sports/summer/');
const winterHubClient = new MessageHubClient(window.location.origin + '/Message/', 'sports/winter/');
const notificationsClient = new MessageHubClient(window.location.origin + '/Message/', 'sports/notification');

var summerPromise = summerHubClient.connect();

winterHubClient.registerApi('question', payload => {
  return `Answer to ${payload}`;
});
var winterPromise = winterHubClient.connect();

window.addEventListener('topic-message', e => {
  const span = document.getElementById('response');
  span.append(`${e.detail.topic}: ${e.detail.message}\n`);
});
var notificationsPromise = notificationsClient.connect();

await summerPromise;
await winterPromise;
await notificationsPromise;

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

