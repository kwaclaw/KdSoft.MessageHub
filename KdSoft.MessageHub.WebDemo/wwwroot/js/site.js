import { MessageHubApi, ConnectorOptions } from './messageHubApi.js';

const messageHubApi = new MessageHubApi(window.location.origin + '/Message/', 'sports/winter');
messageHubApi.connect();

const sendBtn = document.querySelector('.send-btn');
sendBtn.addEventListener('click', async () => {
  await messageHubApi.voidCall('Hello From the Web', 'XXs-wb6yGEy-faP7wo33XA');
});