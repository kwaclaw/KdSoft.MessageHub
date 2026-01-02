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

        async Task StartMessageEventStream<S>(string subscriberId, TimeSpan? inactivityPeriod, CancellationToken cancelToken) where S : HubSubscription<M> {
            var subscription = _topicManager.SubscribeTopic<S>(Request.Path, subscriberId, inactivityPeriod);

            var clientConnectionTask = subscription.AddClientConnection(Response, cancelToken);
            var finished = await clientConnectionTask.ConfigureAwait(false);
            if (finished)
                _logger.LogInformation("Finished SSE connection: {subscriberId}", subscriberId);
            else
                _logger.LogInformation("Cancelled SSE connection: {subscriberId}", subscriberId);
        }

        protected record EvaluatedClientContext(string? ClientId, TimeSpan? InactivityPeriod, string? ClientIdMsg);

        /// <summary>
        /// Evaluates the client context and returns the client id and inactivity period.
        /// </summary>
        /// <param name="clientGuid"></param>
        /// <param name="clientContext"></param>
        /// <remarks>It is possible that the same clientGuid can generate different client ids depending on clientContext,
        /// for instance, when multiple tabs on the same browser/origin are connecting.</remarks>
        protected virtual Task<EvaluatedClientContext> EvaluateClientContext(string? clientGuid, string? clientContext) => Task.FromResult(new EvaluatedClientContext(clientGuid, null, null));

        [HttpGet("/{clientGuid}")]
        public virtual async Task<IActionResult> GetEvents<S>(string clientGuid, [FromQuery] string? clientContext, CancellationToken cancelToken) where S : HubSubscription<M> {
            var lastEventId = Request.Headers["Last-Event-ID"].ToString();

            var acceptHeaders = Request.Headers[HeaderNames.Accept];
            if (acceptHeaders.Count == 0 || acceptHeaders.Contains(HubConstants.EventStreamHeaderValue) || acceptHeaders.Contains(HubConstants.TextWildCardHeaderValue)) {
                var (clientId, inactivityPeriod, clientIdMsg) = await EvaluateClientContext(clientGuid, clientContext).ConfigureAwait(false);
                if (clientId == null) {
                    var clientIdTitle = "Missing ClientId";  //TODO localize
                    return Problem(clientIdMsg, statusCode: (int)HttpStatusCode.Unauthorized, title: clientIdTitle);
                }
                if (string.IsNullOrEmpty(lastEventId)) {
                    _logger.LogInformation("Connected SSE: {clientGuid}:{clientContext}", WebUtility.UrlEncode(clientGuid), WebUtility.UrlEncode(clientContext));
                }
                else {
                    _logger.LogInformation("Reconnected SSE: {clientId} - Last event id: {lastEventId}", WebUtility.UrlEncode(clientId), WebUtility.UrlEncode(lastEventId));
                }

                await StartMessageEventStream<S>(clientId, inactivityPeriod, cancelToken).ConfigureAwait(false);

                // OkResult not right here, tries to set status code which is not allowed once the response has started
                return new EmptyResult();
            }
            var pd = new ProblemDetails {
                Status = (int)HttpStatusCode.NotAcceptable,
                //Title = Strings.Not_An_Interop_Request,  //TODO where to get localized message from?
            };
            var sseTitle = "Not an SSE request"; //TODO localize
            return Problem(statusCode: (int)HttpStatusCode.NotAcceptable, title: sseTitle);
        }

        #endregion

        //TODO : add an API to make an async call from server to client: Post message (SSE), receive response (HTTP), complete Task

        //TODO add a client-side class to make an async call to another client: send request (HTTP) receive response (SSE), complete Task

        #region Messages Infrastructure

        ///// <summary>
        ///// Posts Server Sent Event message to existing connection identified in request.Recipient.
        ///// </summary>
        ///// <param name="message"></param>
        ///// <param name="topic">The topic the message gets posted to. Muste be a URL path.</param>
        ///// <param name="eventName">Can be omitted when the call is wrapped by another ActionMethod.</param>
        ///// <remarks>When the call is wrapped by another ActionMethod then the eventName will be the name of the other ActionMethod.</remarks>
        //[HttpPost("/{*topic}")]
        //public virtual Task<IActionResult> PostMessage([FromBody] Message message, string topic, [CallerMemberName] string eventName = "default") {
        //    try {
        //        var result = _topicManager.TryWriteMessage(CreateEvent(message, topic, eventName));

        //        var msg = result ? "Posted Server Sent Event" : "Failed to post Server Sent Event";
        //        _logger.LogInformation(
        //            "{msg}: {eventName}:{eventId} - {sender} -> {recipient}",
        //            WebUtility.UrlEncode(msg), WebUtility.UrlEncode(eventName), WebUtility.UrlEncode(message.EventId), WebUtility.UrlEncode(message.Correlation?.Sender), WebUtility.UrlEncode(message.Recipient)
        //        );

        //        return Task.FromResult((IActionResult)Ok(result));
        //    }
        //    catch (Exception ex) {
        //        return Task.FromResult((IActionResult)BadRequest(ex));
        //    }
        //}

        /// <summary>
        /// Posts message with payload of type P to topic.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to post.</param>
        [HttpPost("/{*topic}")]
        public virtual Task<IActionResult> PostMessage<P>(string topic, [FromBody] Message<P> message ) where P : class {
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
