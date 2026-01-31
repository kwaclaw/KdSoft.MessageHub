using System.Net;
using System.Runtime.InteropServices;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    [ApiController]
    [Route("[controller]/[action]/{**topic}")]
    public abstract class HubController<M, S, T>: ControllerBase
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
        where T : TopicBase<T>, new()
    {
        protected readonly HubTopicManager<M, S, T> _topicManager;
        protected readonly ILogger _logger;

        protected HubController(HubTopicManager<M, S, T> topicManager, ILogger logger) {
            this._topicManager = topicManager;
            this._logger = logger;
        }

        #region Server Events for SSE Client

        async Task StartMessageEventStream(string topic, string subscriberId, CancellationToken cancelToken) {
            var (inactivityPeriod, isAbsoluteTimeout) = GetInactivityPeriod(topic);
            var subscription = _topicManager.SubscribeTopic(topic, subscriberId, inactivityPeriod, isAbsoluteTimeout);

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
        protected virtual (TimeSpan?, bool?) GetInactivityPeriod(string topic) {
            // by default, no per-topic or per request inactivity period is defined
            return (null, null);
        }

        /// <summary>
        /// Subscribes to server-sent events on the given topic.
        /// </summary>
        [HttpGet]
        public virtual async Task<IActionResult> Subscribe(string topic, [FromQuery] string? subscriberId, CancellationToken cancelToken) {
            var lastEventId = Request.Headers["Last-Event-ID"].ToString();
            subscriberId ??= Request.Headers[HubConstants.SubscriberIdHeader];

            var acceptHeaders = Request.Headers.Accept;
            if (acceptHeaders.Count == 0 || acceptHeaders.Contains(HubConstants.EventStreamHeaderValue) || acceptHeaders.Contains(HubConstants.TextWildCardHeaderValue)) {
                if (subscriberId == null) {
                    Span<byte> bytes = stackalloc byte[16];
                    var subscriberGuid = Guid.NewGuid();
                    MemoryMarshal.Write(bytes, in subscriberGuid);
                    subscriberId = WebEncoders.Base64UrlEncode(bytes);
                }

                if (string.IsNullOrEmpty(lastEventId)) {
                    _logger.LogInformation("Connected SSE: {subscriberId}", WebUtility.UrlEncode(subscriberId));
                }
                else {
                    _logger.LogInformation("Reconnected SSE: {subscriberId} - Last event id: {lastEventId}", WebUtility.UrlEncode(subscriberId), WebUtility.UrlEncode(lastEventId));
                }

                await StartMessageEventStream(topic, subscriberId, cancelToken).ConfigureAwait(false);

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
        /// Posts message with payload of type P to topic's suscription channels without waiting.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to post.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="subId">If given, only the subscriptions with this ID receives the message.</param>
        protected IActionResult Post<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact, [FromQuery] string? subId) {
            try {
                var writeResult = _topicManager.TryWriteMessage<P>(topic, message, exact, subId);

                foreach (var (sub, posted) in writeResult) {
                    var msg = posted ? "Posted to" : "Failed to post to";
                    _logger.LogInformation(
                        "{msg} '{topic}': '{sender}' -> '{subscriberId}'",
                        msg, WebUtility.UrlEncode(topic), WebUtility.UrlEncode(message.Correlation?.Sender), WebUtility.UrlEncode(sub.SubscriberId)
                    );
                }

                return Ok(writeResult);
            }
            catch (Exception ex) {
                return BadRequest(ex);
            }
        }

        /// <summary>
        /// Sends message with payload of type P to topic's suscription channels, waiting until written to the channels.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to send.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="subId">If given, only the subscriptions with this ID receives the message.</param>
        protected async Task<IActionResult> Send<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact, [FromQuery] string? subId) {
            try {
                var writeResult = await _topicManager.WriteMessageAsync<P>(topic, message, exact, subId).ConfigureAwait(false);

                foreach (var sub in writeResult) {
                    _logger.LogInformation(
                        "Sent to '{topic}': '{sender}' -> '{subscriberId}'",
                        WebUtility.UrlEncode(topic), WebUtility.UrlEncode(message.Correlation?.Sender), WebUtility.UrlEncode(sub.SubscriberId)
                    );
                }

                return Ok();
            }
            catch (Exception ex) {
                return BadRequest(ex);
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
