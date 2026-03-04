using System.Net;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Mvc;

namespace KdSoft.MessageHub
{
    [ApiController]
    [Route("[controller]/[action]/{**topic}")]
    public abstract class HubController<M, S, T>(HubMessageService<M, S, T> hubMessageService): ControllerBase
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
        where T : TopicBase<T>, new()
    {
        protected readonly HubMessageService<M, S, T> _hubMessageService = hubMessageService;

        #region Server Events for SSE Client

        /// <summary>
        /// Initiates a subscription to a server-sent events (SSE) stream for the specified topic.
        /// </summary>
        /// <remarks>The request must include an Accept header indicating support for server-sent events
        /// ("text/event-stream") or a wildcard ("text/*"). If the Accept header is not valid for SSE, the method
        /// returns a 406 Not Acceptable response. The subscription remains active until the client disconnects or the
        /// cancellation token is triggered.</remarks>
        /// <param name="topic">The name of the topic to subscribe to. Determines which stream of events the client will receive.</param>
        /// <param name="cancelToken">A cancellation token that can be used to cancel the subscription operation.</param>
        /// <param name="lastEventId">The ID of the last event received by the client. Passed as HTTP header.
        /// Used to resume the event stream from the last known event.</param>
        /// <param name="subscriberId">The ID of the subscriber. Passed as HTTP header. Used to identify the client in the event stream.</param>
        /// <returns>An empty result if the subscription is successfully initiated; otherwise, a problem response with status
        /// code 406 (Not Acceptable) if the request does not specify an SSE-compatible Accept header.</returns>
        [HttpGet]
        public virtual async Task<IActionResult> Subscribe(string topic, CancellationToken cancelToken) {
            var lastEventId = Request.Headers[HubConstants.LastEventIdHeader].ToString();
            var subscriberId = Request.Headers[HubConstants.SubscriberIdHeader];

            var acceptHeaders = Request.Headers.Accept;
            if (acceptHeaders.Count == 0 || acceptHeaders.Contains(HubConstants.EventStreamHeaderValue) || acceptHeaders.Contains(HubConstants.TextWildCardHeaderValue)) {
                await _hubMessageService.StartMessageEventStream(Response, topic, subscriberId, lastEventId, cancelToken).ConfigureAwait(false);
                // OkResult not right here, tries to set status code which is not allowed once the response has started
                return new EmptyResult();
            }
            var sseTitle = "Not an SSE request"; //TODO localize
            return Problem(statusCode: (int)HttpStatusCode.NotAcceptable, title: sseTitle);
        }

        #endregion

        #region Messages Infrastructure

        /// <summary>
        /// Posts message with payload of type P to the topic's suscription channels without waiting.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to post.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="recipientId">If given, only the subscriptions with this ID receives the message. Passed as HTTP header.</param>
        protected IActionResult Post<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact) {
            // recommended to use header instead of query parameter to keep recipientId protected
            var recipientId = Request.Headers[HubConstants.RecipientIdHeader];
            try {
                var writeResult = _hubMessageService.Post(topic, message, exact, recipientId);
                return Ok(writeResult);
            }
            catch (Exception ex) {
                return BadRequest(ex);
            }
        }

        /// <summary>
        /// Sends message with payload of type P to the topic's suscription channels, waiting until written to the channels.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to send.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="recipientId">If given, only the subscriptions with this ID receives the message. Passed as HTTP header.</param>
        protected async Task<IActionResult> Send<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact) {
            // recommended to use header instead of query parameter to keep recipientId protected
            var recipientId = Request.Headers[HubConstants.RecipientIdHeader];
            try {
                await _hubMessageService.Send(topic, message, exact, recipientId).ConfigureAwait(false);
                return Ok();
            }
            catch (Exception ex) {
                return BadRequest(ex);
            }
        }

        #endregion
    }
}
