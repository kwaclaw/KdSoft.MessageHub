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
        /// Subscribes to server-sent events on the given topic.
        /// </summary>
        [HttpGet]
        public virtual async Task<IActionResult> Subscribe(string topic, [FromQuery] string? subscriberId, CancellationToken cancelToken) {
            var lastEventId = Request.Headers[HubConstants.LastEventIdHeader].ToString();
            subscriberId ??= Request.Headers[HubConstants.SubscriberIdHeader];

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
        /// <param name="recipientId">If given, only the subscriptions with this ID receives the message.</param>
        protected IActionResult Post<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact, [FromQuery] string? recipientId) {
            // recommended to use header instead of query parameter to keep recipientId protected
            recipientId ??= Request.Headers[HubConstants.RecipientIdHeader];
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
        /// <param name="recipientId">If given, only the subscriptions with this ID receives the message.</param>
        protected async Task<IActionResult> Send<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact, [FromQuery] string? recipientId) {
            // recommended to use header instead of query parameter to keep recipientId protected
            recipientId ??= Request.Headers[HubConstants.RecipientIdHeader];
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
