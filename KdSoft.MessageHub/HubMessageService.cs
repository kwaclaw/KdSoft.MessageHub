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
    public partial class HubMessageService<M, S, T>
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
                Log.ConnectedSse(_logger, subscriberId);
            }
            else {
                Log.ReconnectedSse(_logger, subscriberId, lastEventId);
            }

            var (inactivityPeriod, isAbsoluteTimeout) = GetInactivityPeriod(topic);
            var subscription = _topicManager.SubscribeTopic(topic, subscriberId, inactivityPeriod, isAbsoluteTimeout);

            var newConnection = new HubConnection(response, cancelToken);
            var clientConnectionTask = subscription.AddClientConnection(newConnection);

            var finished = await clientConnectionTask.ConfigureAwait(false);
            if (finished)
                Log.FinishedSse(_logger, subscriberId);
            else
                Log.CancelledSse(_logger, subscriberId);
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
                if (posted)
                    Log.PostedToSse(_logger, topic, message.Correlation?.Sender, sub.SubscriberId);
                else
                    Log.FailedPostingToSse(_logger, topic, message.Correlation?.Sender, sub.SubscriberId);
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
            _ = await _topicManager.WriteMessageAsync<P>(topic, message, exact, subscriberId).ConfigureAwait(false);
            Log.SentToSse(_logger, topic, message.Correlation?.Sender, subscriberId);
        }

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

        /// <summary>
        /// Provides strongly-typed logging methods for tracking Server-Sent Events (SSE) connection lifecycle events
        /// and message delivery operations.
        /// </summary>
        /// <remarks>
        /// Using these methods helps ensure consistent log formatting and improves performance by minimizing
        /// unnecessary string formatting when the log level is disabled.</remarks>
        /// <remarks>To sanitize log messages, use a properly configured <see cref="ILoggerProvider"/>.</remarks>
        public static partial class Log
        {
            [LoggerMessage(EventId = 13, Level = LogLevel.Information, Message = "Connected SSE: {SubscriberId}")]
            public static partial void ConnectedSse(ILogger logger, string? subscriberId);

            [LoggerMessage(EventId = 14, Level = LogLevel.Information, Message = "Reconnected SSE: {SubscriberId} - Last event id: {LastEventId}")]
            public static partial void ReconnectedSse(ILogger logger, string? subscriberId, string? lastEventId);

            [LoggerMessage(EventId = 15, Level = LogLevel.Information, Message = "Finished SSE connection: {SubscriberId}")]
            public static partial void FinishedSse(ILogger logger, string subscriberId);

            [LoggerMessage(EventId = 16, Level = LogLevel.Information, Message = "Cancelled SSE connection: {SubscriberId}")]
            public static partial void CancelledSse(ILogger logger, string subscriberId);

            [LoggerMessage(EventId = 17, Level = LogLevel.Information, Message = "Posted to '{Topic}': '{Sender}' -> '{SubscriberId}'")]
            public static partial void PostedToSse(ILogger logger, string topic, string? sender, string? subscriberId);

            [LoggerMessage(EventId = 18, Level = LogLevel.Error, Message = "Failed to post to '{Topic}': '{Sender}' -> '{SubscriberId}'")]
            public static partial void FailedPostingToSse(ILogger logger, string topic, string? sender, string? subscriberId);

            [LoggerMessage(EventId = 19, Level = LogLevel.Information, Message = "Sent to '{Topic}': '{Sender}' -> '{SubscriberId}'")]
            public static partial void SentToSse(ILogger logger, string topic, string? sender, string? subscriberId);
        }

    }
}
