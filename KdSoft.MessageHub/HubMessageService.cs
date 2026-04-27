using System.Collections.Concurrent;
using System.Collections.Immutable;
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
        protected readonly ConcurrentDictionary<string, TaskCompletionsHolder> _callCompletionMap = new();
        protected readonly ILogger _logger;
        protected int _correlationId = 0;

        protected HubMessageService(HubTopicManager<M, S, T> topicManager, ILogger logger) {
            this._topicManager = topicManager;
            this._logger = logger;
        }

        static string CreateSubscriberId() {
            Span<byte> bytes = stackalloc byte[16];
            var subscriberGuid = Guid.NewGuid();
            MemoryMarshal.Write(bytes, in subscriberGuid);
            return WebEncoders.Base64UrlEncode(bytes);
        }
        public string SubscriberId { get; } = CreateSubscriberId();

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
            var clientConnectionTask = subscription.UpdateClientConnection(newConnection, lastEventId);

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
        /// <param name="topic">The topic the message gets posted to. Must be a relativeURL path without a trailing slash.</param>
        /// <param name="message">Message to post.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="recipientId">If given, only the subscriptions with this ID receives the message.</param>
        public List<(S, bool)> Post<P>(
            string topic,
            [FromBody] Message<P> message,
            [FromQuery] bool exact,
            [FromQuery] string? recipientId
        ) {
            topic = topic.Trim('/'); // ensure topic is in correct format
            var writeResult = _topicManager.TryWriteMessage<P>(topic, message, exact, recipientId);

            foreach (var (sub, posted) in writeResult) {
                if (posted)
                    Log.PostedToSse(_logger, topic, message.Correlation?.Sender, sub.SubscriberId);
                else
                    Log.PostToSseError(_logger, topic, message.Correlation?.Sender, sub.SubscriberId);
            }

            return writeResult;
        }

        /// <summary>
        /// Sends message with payload of type P to the topic's suscription channels, waiting until written to the channels.
        /// </summary>
        /// <typeparam name="P">Type of payload.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a relativeURL path without a trailing slash.</param>
        /// <param name="message">Message to send.</param>
        /// <param name="exact">If true, topic must match exactly; otherwise, ancestor topics are included.</param>
        /// <param name="recipientId">If given, only the subscriptions with this ID receives the message.</param>
        public async Task<List<S>> Send<P>(
            string topic,
            [FromBody] Message<P> message,
            [FromQuery] bool exact,
            [FromQuery] string? recipientId
        ) {
            topic = topic.Trim('/'); // ensure topic is in correct format
            var writeResult = await _topicManager.WriteMessageAsync<P>(topic, message, exact, recipientId).ConfigureAwait(false);
            Log.SentToSse(_logger, topic, message.Correlation?.Sender, recipientId);
            return writeResult;
        }

        /// <summary>
        /// Sends a message to the specified topic and asynchronously returns a list of subscribers that received the message.
        /// </summary>
        /// <remarks>This method is asynchronous and may take time to complete depending on the underlying
        /// message handling implementation. The returned list may be empty if no subscribers match the specified
        /// criteria.</remarks>
        /// <typeparam name="P"></typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a relativeURL path without a trailing slash.</param>
        /// <param name="requestMessage">The payload of the message to send. This can be any object, or null if no payload is required.</param>
        /// <param name="exact">true to send the message only to subscribers whose topic matches exactly; otherwise, false to allow partial
        /// or pattern-based matches.</param>
        /// <param name="recipientId">An optional identifier specifying a single recipient. If provided, the message is sent only to this
        /// recipient; otherwise, it is sent to all matching subscribers.</param>
        /// <returns>A list of subscribers that received the message, represented by their subscriber identifiers.</returns>
        public async Task<List<S>> VoidCallAsync<P>(
            string topic,
            P? requestMessage,
            bool exact,
            string? recipientId = null
        ) {
            topic = topic.Trim('/'); // ensure topic is in correct format
            var message = new Message<P> {
                Payload = requestMessage
            };
            var writeResult = await _topicManager.WriteMessageAsync<P>(topic, message, exact, recipientId).ConfigureAwait(false);
            if (_logger.IsEnabled(LogLevel.Information)) {
                var subscriberIds = writeResult.Select(s => s.SubscriberId);
                Log.VoidCall(_logger, topic, subscriberIds);
            }
            return writeResult;
        }

        protected class TaskCompletionsHolder(ImmutableDictionary<string, TaskCompletionSource<object?>> value)
        {
            public ImmutableDictionary<string, TaskCompletionSource<object?>> Value { get; set; } = value;
        }

        /// <summary>
        /// Initiates an asynchronous return call to all subscribers of the specified topic, sending a request message
        /// and preparing to receive responses from each subscriber within the given timeout period.
        /// </summary>
        /// <remarks>Each TaskCompletionSource in the returned dictionary can be awaited to receive the
        /// corresponding subscriber's response or observe a timeout. If no subscribers are available, the returned
        /// dictionary will be empty.</remarks>
        /// <typeparam name="P">The type of the request message to be sent to the subscribers.</typeparam>
        /// <param name="topic">The topic the message gets posted to. Must be a relativeURL path without a trailing slash.</param>
        /// <param name="requestMessage">The request message to send to subscribers. This value can be null if no payload is required.</param>
        /// <param name="exact">true to send the message only to subscribers that exactly match the topic; otherwise, false to include
        /// subscribers of related topics.</param>
        /// <param name="recipientId">An optional identifier specifying a particular recipient. If null, the message is sent to all matching
        /// subscribers.</param>
        /// <param name="responseTimeout">The maximum duration to wait for responses from subscribers before canceling the operation.</param>
        /// <returns>A dictionary mapping subscriber identifiers to TaskCompletionSource objects, each representing the pending
        /// response from a subscriber.</returns>
        /// <exception cref="InvalidOperationException">Thrown if the method is unable to register the return call for response tracking.</exception>
        public async Task<ImmutableDictionary<string, TaskCompletionSource<object?>>> ReturnCallAsync<P>(
            string topic,
            P? requestMessage,
            bool exact,
            string? recipientId = null,
            TimeSpan responseTimeout = default
        ) {
            topic = topic.Trim('/'); // ensure topic is in correct format
            var correlationId = $"{SubscriberId}:{Interlocked.Increment(ref _correlationId)}";

            var tcsHolder = new TaskCompletionsHolder([]);
            if (!_callCompletionMap.TryAdd(correlationId, tcsHolder)) {
                throw new InvalidOperationException("Could not add resolvers for return call.");
            }

            try {
                var message = new Message<P> {
                    Correlation = new Correlation {
                        Id = correlationId,
                        Sender = SubscriberId
                    },
                    Payload = requestMessage
                };

                var writeResult = await _topicManager.WriteMessageAsync<P>(topic, message, exact, recipientId).ConfigureAwait(false);
                var builder = ImmutableDictionary.CreateBuilder<string, TaskCompletionSource<object?>>();
                foreach (var subscriber in writeResult) {
                    var tcs = new TaskCompletionSource<object?>();
                    builder.Add(new KeyValuePair<string, TaskCompletionSource<object?>>(subscriber.SubscriberId, tcs));
                }
                tcsHolder.Value = builder.ToImmutable();
                if (_logger.IsEnabled(LogLevel.Information)) {
                    var subscriberIds = writeResult.Select(s => s.SubscriberId);
                    Log.ReturnCall(_logger, topic, subscriberIds);
                }

                using var timeoutSource = new CancellationTokenSource(responseTimeout);
                timeoutSource.Token.Register(() => {
                    foreach (var entry in tcsHolder.Value) {
                        if (entry.Value.TrySetCanceled()) {
                            Log.TimedoutReturnCall(_logger, topic, entry.Key);
                        }
                    }
                });

                return tcsHolder.Value;
            }
            finally {
                // schedule cleanup of the TaskCompletionSources after all of them have completed, either by success, failure or timeout
                var resolverTasks = tcsHolder.Value.Select(entry => entry.Value.Task);
                _ = Task.WhenAll(resolverTasks).ContinueWith(rt => {
                    _callCompletionMap.TryRemove(correlationId, out _);
                }, TaskContinuationOptions.ExecuteSynchronously);
            }
        }

        /// <summary>
        /// Attempts to complete a pending return call for the specified correlation by setting the result on the
        /// associated task.
        /// </summary>
        /// <remarks>This method only completes the call if a matching TaskCompletionSource exists for both the
        /// correlation ID and sender. If no such entry is found, the method returns false and no result is set.
        /// All pending calls are eventually cleaned up by the completion logic in ReturnCallAsync.</remarks>
        /// <param name="correlation">The correlation information that uniquely identifies the call and its sender.</param>
        /// <param name="result">The result to set for the pending call. This value can be null if no result is available.</param>
        /// <returns>true if the return call was successfully completed; otherwise, false.</returns>
        public bool CompleteReturnCall(Correlation correlation, object? result) {
            if (!_callCompletionMap.TryGetValue(correlation.Id, out var tcsHolder)) {
                return false;
            }
            // we dont need to remove the TaskCompletionSources, because all of them will terminate, either
            // by success, failure or timeout, and then the finally clause in ReturnCallAsync will clean them up
            if (tcsHolder.Value.TryGetValue(correlation.Sender, out var tcs)) {
                tcs.TrySetResult(result);
                Log.CompletedReturnCall(_logger, correlation.Id, correlation.Sender);
                return true;
            }
            return false;
        }

        /// <summary>
        /// Attempts to set an exception on the pending return call associated with the specified correlation identifier
        /// and sender.
        /// </summary>
        /// <remarks>This method checks for an active TaskCompletionSource matching the provided
        /// correlation identifier and sender. If found, it sets the specified exception, causing the awaiting task to
        /// complete with an error. If no matching pending call exists, the method returns false and no action is taken.
        /// All pending calls are eventually cleaned up by the completion logic in ReturnCallAsync.</remarks>
        /// <param name="correlation">The correlation information that uniquely identifies the call and its sender.</param>
        /// <param name="error">The exception to set on the corresponding pending return call. This exception will be propagated to the
        /// awaiting task.</param>
        /// <returns>true if the exception was successfully set on the pending return call; otherwise, false.</returns>
        public bool FailReturnCall(Correlation correlation, Exception error) {
            if (!_callCompletionMap.TryGetValue(correlation.Id, out var tcsHolder)) {
                return false;
            }
            // we dont need to remove the TaskCompletionSources, because all of them will terminate, either
            // by success, failure or timeout, and then the finally clause in ReturnCallAsync will clean them up
            if (tcsHolder.Value.TryGetValue(correlation.Sender, out var tcs)) {
                tcs.TrySetException(error);
                Log.FailedReturnCall(_logger, correlation.Id, correlation.Sender);
                return true;
            }
            return false;
        }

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
            public static partial void PostToSseError(ILogger logger, string topic, string? sender, string? subscriberId);

            [LoggerMessage(EventId = 19, Level = LogLevel.Information, Message = "Sent to '{Topic}': '{Sender}' -> '{SubscriberId}'")]
            public static partial void SentToSse(ILogger logger, string topic, string? sender, string? subscriberId);

            [LoggerMessage(EventId = 20, Level = LogLevel.Information, Message = "Server Void Call to '{Topic}': -> '{SubscriberIds}'", SkipEnabledCheck = true)]
            public static partial void VoidCall(ILogger logger, string topic, IEnumerable<string> subscriberIds);

            [LoggerMessage(EventId = 21, Level = LogLevel.Information, Message = "Server Return Call to '{Topic}': -> '{SubscriberIds}'", SkipEnabledCheck = true)]
            public static partial void ReturnCall(ILogger logger, string topic, IEnumerable<string> subscriberIds);

            [LoggerMessage(EventId = 22, Level = LogLevel.Information, Message = "Completed Return Call to '{Topic}' from '{SubscriberId}'")]
            public static partial void CompletedReturnCall(ILogger logger, string topic, string subscriberId);

            [LoggerMessage(EventId = 23, Level = LogLevel.Information, Message = "Failed Return Call to '{Topic}' from '{SubscriberId}'")]
            public static partial void FailedReturnCall(ILogger logger, string topic, string subscriberId);

            [LoggerMessage(EventId = 24, Level = LogLevel.Information, Message = "Timed out Return Call to '{Topic}' from '{SubscriberId}'")]
            public static partial void TimedoutReturnCall(ILogger logger, string topic, string subscriberId);
        }
    }
}
