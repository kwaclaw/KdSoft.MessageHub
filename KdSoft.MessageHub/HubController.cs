using System.Net;
using System.Runtime.CompilerServices;
using System.Text.Json;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using Microsoft.Net.Http.Headers;

namespace KdSoft.MessageHub
{
    [ApiController]
    [Route("[controller]/[action]")]
    public abstract class HubController<M, T>: ControllerBase
        where M : ServerSentEvent, new()
        where T : Topic
    {
        protected readonly HubTopicManager<M, T> _topicManager;
        protected readonly ILogger _logger;

        protected HubController(HubTopicManager<M, T> topicManager, ILogger logger) {
            this._topicManager = topicManager;
            this._logger = logger;
        }

        #region Server Events for SSE Client

        async Task StartMessageEventStream<S>(string topic, string subscriberId, CancellationToken cancelToken) where S : HubSubscription<M> {
            var (inactivityPeriod, isAbsoluteTimeout) = GetInactivityPeriod(topic);
            var subscription = _topicManager.SubscribeTopic<S>(topic, subscriberId, inactivityPeriod, isAbsoluteTimeout);

            var clientConnectionTask = subscription.AddClientConnection(Response, cancelToken);
            var finished = await clientConnectionTask.ConfigureAwait(false);
            if (finished)
                _logger.LogInformation("Finished SSE connection: {subscriberId}", subscriberId);
            else
                _logger.LogInformation("Cancelled SSE connection: {subscriberId}", subscriberId);
        }

        /// <summary>
        /// Gets the inactivity period for the given topic or request headers/parameters.
        /// </summary>
        protected virtual (TimeSpan?, bool) GetInactivityPeriod(string topic) {
            // by default, no per-topic or per request inactivity period
            return (null, false);
        }

        /// <summary>
        /// Subscribes to server-sent events on the given topic.
        /// </summary>
        [HttpGet("/{*topic}")]
        public virtual async Task<IActionResult> Subscribe<S>(string topic, [FromQuery] string? subscriberId, CancellationToken cancelToken) where S : HubSubscription<M> {
            var lastEventId = Request.Headers["Last-Event-ID"].ToString();
            subscriberId ??= Request.Headers[HubConstants.SubscriberIdHeader];

            var acceptHeaders = Request.Headers[HeaderNames.Accept];
            if (acceptHeaders.Count == 0 || acceptHeaders.Contains(HubConstants.EventStreamHeaderValue) || acceptHeaders.Contains(HubConstants.TextWildCardHeaderValue)) {
                if (subscriberId == null) {
                    Span<byte> bytes = stackalloc byte[16];
                    var subscriberGuid = Guid.NewGuid();
                    MemoryMarshal.Write(bytes, in subscriberGuid);
                    subscriberId = Convert.ToBase64String(bytes);
                }

                if (string.IsNullOrEmpty(lastEventId)) {
                    _logger.LogInformation("Connected SSE: {subscriberId}", WebUtility.UrlEncode(subscriberId));
                }
                else {
                    _logger.LogInformation("Reconnected SSE: {subscriberId} - Last event id: {lastEventId}", WebUtility.UrlEncode(subscriberId), WebUtility.UrlEncode(lastEventId));
                }

                await StartMessageEventStream<S>(topic, subscriberId, cancelToken).ConfigureAwait(false);

                // OkResult not right here, tries to set status code which is not allowed once the response has started
                return new EmptyResult();
            }
            var sseTitle = "Not an SSE request"; //TODO localize
            return Problem(statusCode: (int)HttpStatusCode.NotAcceptable, title: sseTitle);
        }

        #endregion

        //TODO : add an API to make an async call from server to client: Post message (SSE), receive response (HTTP), complete Task

        //TODO add a client-side class to make an async call to another client: send request (HTTP) receive response (SSE), complete Task

        #region Messages Infrastructure

        /// <summary>
        /// Posts message with payload of type P to topic.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to post.</param>
        [HttpPost("/{*topic}")]
        public virtual Task<IActionResult> PostMessage<P>(string topic, [FromBody] Message<P> message) where P : class {
            try {
                var writeResult = _topicManager.TryWriteMessage(topic, message);

                foreach (var (sub, posted) in writeResult) {
                    var msg = posted ? "Posted to" : "Failed to post to";
                    _logger.LogInformation(
                        "{msg} '{topic}': '{sender}' -> '{subscriberId}'",
                        msg, WebUtility.UrlEncode(topic), WebUtility.UrlEncode(message.Correlation?.Sender), WebUtility.UrlEncode(sub.SubscriberId)
                    );
                }

                return Task.FromResult((IActionResult)Ok(writeResult));
            }
            catch (Exception ex) {
                return Task.FromResult((IActionResult)BadRequest(ex));
            }
        }

        //TODO rename PostMessage to PostClientAsync

        //TODO add CallClientAsync(Request<T> request, [CallerMemberName] string eventName = nameof(T))
        //     Hub/Server makes RPC call to SSE client

        //TODO add CallPeerAsync(Request<T> request, [CallerMemberName] string eventName = nameof(T))
        //     SSE Client makes RPC call to another SSE client

        #endregion
    }
}
