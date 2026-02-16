using System.Net;
using System.Runtime.InteropServices;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    public class HubMessageService<M, S, T>
        where M : ServerSentEvent, new()
        where S : HubSubscription<M>
        where T : TopicBase<T>, new()
    {
        protected readonly HubTopicManager<M, S, T> _topicManager;
        protected readonly ILogger _logger;

        protected HubMessageService(HubTopicManager<M, S, T> topicManager, ILogger logger) {
            this._topicManager = topicManager;
            this._logger = logger;
        }

        /// <summary>
        /// Starts a server-sent event (SSE) message event stream for the given topic and subscriber.
        /// </summary>
        /// <param name="response">The HTTP response to write the SSE events to.</param>
        /// <param name="topic">The topic to subscribe to.</param>
        /// <param name="subscriberId">The subscriber ID. If null, a new ID will be generated.</param>
        /// <param name="lastEventId">The ID of the last event received by the client.</param>
        /// <param name="cancelToken">A cancellation token to cancel the operation.</param>
        /// <returns>A task representing the asynchronous operation.</returns>
        public async Task StartMessageEventStream(HttpResponse response, string topic, string? subscriberId, string? lastEventId, CancellationToken cancelToken) {
            if (subscriberId == null) {
                Span<byte> bytes = stackalloc byte[16];
                var subscriberGuid = Guid.NewGuid();
                MemoryMarshal.Write(bytes, in subscriberGuid);
                subscriberId = WebEncoders.Base64UrlEncode(bytes);
            }

            if (string.IsNullOrEmpty(lastEventId)) {
                LogConnectedSse(_logger, WebUtility.UrlEncode(subscriberId), default!);
            }
            else {
                LogReconnectedSse(_logger, WebUtility.UrlEncode(subscriberId), WebUtility.UrlEncode(lastEventId), default!);
            }

            var (inactivityPeriod, isAbsoluteTimeout) = GetInactivityPeriod(topic);
            var subscription = _topicManager.SubscribeTopic(topic, subscriberId, inactivityPeriod, isAbsoluteTimeout);

            var newConnection = new HubConnection(response, cancelToken);
            var clientConnectionTask = subscription.AddClientConnection(newConnection);

            var finished = await clientConnectionTask.ConfigureAwait(false);
            if (finished)
                LogFinishedSse(_logger, WebUtility.UrlEncode(subscriberId), default!);
            else
                LogCancelledSse(_logger, WebUtility.UrlEncode(subscriberId), default!);
        }

        /// <summary>
        /// Gets the inactivity period for the given topic or request headers/parameters.
        /// </summary>
        /// <param name="topic">The topic for which to get the inactivity period.</param>
        /// <returns>A tuple containing the inactivity period and a boolean indicating if it is an absolute timeout.</returns>
        /// <remarks>This method can be overridden to provide custom inactivity periods based on the topic or request headers/parameters.</remarks>
        protected virtual (TimeSpan?, bool?) GetInactivityPeriod(string topic) {
            // by default, no per-topic or per request inactivity period is defined
            return (null, null);
        }

        /// <summary>
        /// Posts message with payload of type P to the topic's suscription channels without waiting.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to post.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="subscriberId">If given, only the subscriptions with this ID receives the message.</param>
        public List<(S, bool)> Post<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact, [FromQuery] string? subscriberId) {
            var writeResult = _topicManager.TryWriteMessage<P>(topic, message, exact, subscriberId);

            foreach (var (sub, posted) in writeResult) {
                LogPostedTo(_logger, posted, WebUtility.UrlEncode(topic), WebUtility.UrlEncode(message.Correlation?.Sender), WebUtility.UrlEncode(sub.SubscriberId), default!);
            }

            return writeResult;
        }

        /// <summary>
        /// Sends message with payload of type P to the topic's suscription channels, waiting until written to the channels.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a URL path.</param>
        /// <param name="message">Message to send.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="subscriberId">If given, only the subscriptions with this ID receives the message.</param>
        public async Task Send<P>(string topic, [FromBody] Message<P> message, [FromQuery] bool exact, [FromQuery] string? subscriberId) {
            var writeResult = await _topicManager.WriteMessageAsync<P>(topic, message, exact, subscriberId).ConfigureAwait(false);
            LogSentTo(_logger, WebUtility.UrlEncode(topic), WebUtility.UrlEncode(message.Correlation?.Sender), WebUtility.UrlEncode(subscriberId), default!);
        }

        #region Logging delegates

        static readonly Action<ILogger, string?, Exception> LogConnectedSse = LoggerMessage.Define<string?>(
            LogLevel.Information,
            new EventId(13),
            "Connected SSE: {subscriberId}");
        static readonly Action<ILogger, string?, string?, Exception> LogReconnectedSse = LoggerMessage.Define<string?, string?>(
            LogLevel.Information,
            new EventId(14),
            "Reconnected SSE: {subscriberId} - Last event id: {lastEventId}");
        static readonly Action<ILogger, string, Exception> LogFinishedSse = LoggerMessage.Define<string>(
            LogLevel.Information,
            new EventId(15),
            "Finished SSE connection: {subscriberId}");
        static readonly Action<ILogger, string, Exception> LogCancelledSse = LoggerMessage.Define<string>(
            LogLevel.Information,
            new EventId(16),
            "Cancelled SSE connection: {subscriberId}");
        static readonly Action<ILogger, bool, string, string?, string?, Exception> LogPostedTo = LoggerMessage.Define<bool, string, string?, string?>(
            LogLevel.Information,
            new EventId(17),
            "{posted ? \"Posted to\" : \"Failed to post to\"} '{topic}': '{sender}' -> '{subscriberId}'");
        static readonly Action<ILogger, string, string?, string?, Exception> LogSentTo = LoggerMessage.Define<string, string?, string?>(
            LogLevel.Information,
            new EventId(18),
            "Sent to '{topic}': '{sender}' -> '{subscriberId}'");

        #endregion

        //TODO : add an API to make an async call from server to client: Post message (SSE), receive response (HTTP), complete Task
        //TODO add CallClientAsync(Request<T> request, [CallerMemberName] string eventName = nameof(T))
        //     Hub/Server makes RPC call to SSE client
        /*
        public Task<string> CallClientAsync(M evt, CancellationToken cancelToken) {
            if (!_channel.Writer.TryWrite(evt))
                throw new InvalidOperationException("Could not post event.");

            cancelToken.Register(() => {
                TaskCompletionSource<string>? tcsToCancel;
                lock (_syncObj) {
                    if (!_pendingResponses.Remove(evt.Id, out tcsToCancel)) {
                        return;
                    }
                }
                tcsToCancel.TrySetCanceled();
            });

            lock (_syncObj) {
                var tcs = new TaskCompletionSource<string>();
                _pendingResponses.Add(evt.Id, tcs);
                return tcs.Task;
            }
        }

        public bool CompleteAsyncClientCall(string eventId, string responseJson) {
            TaskCompletionSource<string>? tcs;
            lock (_syncObj) {
                if (!_pendingResponses.Remove(eventId, out tcs))
                    return false;
            }
            return tcs.TrySetResult(responseJson);
        }

        public bool FailAsyncClientCall(string eventId, Exception error) {
            TaskCompletionSource<string>? tcs;
            lock (_syncObj) {
                if (!_pendingResponses.Remove(eventId, out tcs))
                    return false;
            }
            return tcs.TrySetException(error);
        }
        */

    }
}
