using System.Threading.Channels;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    public partial class HubSubscription<M>(
        string subscriberId,
        TimeSpan inactivityPeriod,
        bool isAbsoluteTimeout,
        int eventsBufferSize,
        ILogger<HubSubscription<M>> logger,
        Channel<M>? channel = default
    ): SubscriptionBase<M>(subscriberId, inactivityPeriod, isAbsoluteTimeout, channel) where M : ServerSentEvent
    {
        protected readonly int _eventsBufferSize = eventsBufferSize <= 0
            ? throw new ArgumentOutOfRangeException(nameof(eventsBufferSize), "Events buffer size must be greater than zero.")
            : eventsBufferSize;
        protected readonly ILogger<HubSubscription<M>> _logger = logger;
        protected readonly Queue<M> _lastEventsBuffer = new(eventsBufferSize);

        int _isProcessing = 0;
        Task? _processingTask;

        protected int _eventId;
        HubConnection? _connection;

        public override bool TryWriteMessage(M msg) {
            var newEventId = Interlocked.Increment(ref _eventId);
            msg.Id = newEventId.ToString();
            return base.TryWriteMessage(msg);
        }

        public override ValueTask WriteMessageAsync(M msg) {
            var newEventId = Interlocked.Increment(ref _eventId);
            msg.Id = newEventId.ToString();
            return base.WriteMessageAsync(msg);
        }

        // this runs on a single thread
        async Task<bool> PushMessages() {
            var clientConnection = _connection;
            if (clientConnection == null) {
                return true;
            }

            bool keepPushing = true;

            while (_channel.Reader.TryRead(out var sse)) {
                if (sse.Event == HubConstants.CloseEvent) {
                    keepPushing = false;
                }

                // use _lastEventsBuffer to keep track of the last N events (like ring buffer),
                // so we can resend them if the client reconnects with a Last-Event-ID header
                if (_lastEventsBuffer.Count >= _eventsBufferSize) {
                    _lastEventsBuffer.Dequeue();
                }
                _lastEventsBuffer.Enqueue(sse);

                string msg = sse.Event == HubConstants.KeepAliveEvent
                    ? ":\n\n"
                    : $"event:{sse.Event}\nid:{sse.Id}\ndata:{sse.Data}\n\n";

                if (keepPushing && !_isAbsoluteTimeout) {
                    // update last used time stamp so we know that we need to send keep-alive messages
                    Used();
                }

                bool written;
                try {
                    written = await clientConnection.WriteAsync(msg);
                }
                catch (Exception ex) {
                    written = false;
                    Log.SseWriteError(_logger, ex);
                }
                if (!written) {
                    var oldConnection = Interlocked.Exchange(ref _connection, null);
                    oldConnection?.SetResult(false);
                }

                Log.EventPushed(_logger, string.IsNullOrWhiteSpace(sse.Event) ? "" : sse.Event, sse.Id ?? "", SubscriberId);
            }


            bool flushed;
            try {
                flushed = await clientConnection.FlushAsync();
            }
            catch (Exception ex) {
                flushed = false;
                Log.SseFlushError(_logger, ex);
            }
            if (!flushed) {
                var oldConnection = Interlocked.Exchange(ref _connection, null);
                oldConnection?.SetResult(false);
            }

            return keepPushing;
        }

        async Task ProcessMessages() {
            bool cancelled = false;
            try {
                while (await _channel.Reader.WaitToReadAsync().ConfigureAwait(false)) {
                    var queueClosed = !await PushMessages().ConfigureAwait(false);
                    if (queueClosed) {
                        _channel.Writer.TryComplete();
                    }
                }
            }
            catch (OperationCanceledException) {
                cancelled = true;
            }
            finally {
                _isProcessing = 0;
                var oldConnection = Interlocked.Exchange(ref _connection, null);
                oldConnection?.SetResult(!cancelled);
            }
        }

        void ActivateProcessing(HubConnection clientConnection, string? lastEventId) {
            var oldConnection = Interlocked.Exchange(ref _connection, clientConnection);
            oldConnection?.SetResult(false);

            // If we need to catch up, get all messages since lastEventId and replay them into the channel,
            // so they will be processed in order with new messages/
            if (!string.IsNullOrEmpty(lastEventId)) {
                // remove all events from the buffer that are older than lastEventId
                var foundLastEventId = false;
                while (_lastEventsBuffer.TryDequeue(out var sse)) {
                    foundLastEventId = foundLastEventId || string.Equals(sse.Id, lastEventId, StringComparison.Ordinal);
                    if (foundLastEventId) {
                        _channel.Writer.TryWrite(sse);
                        break;
                    }
                }
                if (foundLastEventId) {
                    while (_lastEventsBuffer.TryDequeue(out var sse)) {
                        _channel.Writer.TryWrite(sse);
                    }
                }
            }

            if (Interlocked.CompareExchange(ref _isProcessing, 1, 0) == 0) {
                _processingTask = ProcessMessages();
                _processingTask.ContinueWith((tsk) => {
                    if (tsk.IsFaulted) {
                        Log.ProcessSseMessagesError(_logger, tsk.Exception);
                    }
                }, TaskContinuationOptions.ExecuteSynchronously);
            }
        }

        /// <summary>
        /// Starts processing queued messages/events for the given <see cref="HubConnection"/> instance.
        /// </summary>
        /// <returns><c>true</c> when finished normally, <c>false</c> when cancelled.</returns>
        public async Task<bool> UpdateClientConnection(HubConnection clientConnection, string? lastEventId) {
            int remainingMSecs = 0;
            if (_inactivityPeriod > TimeSpan.Zero && IsAbsoluteTimeout) {
                var queueAgeMSecs = Environment.TickCount - TimeStamp;
                remainingMSecs = (int)_inactivityPeriod.TotalMilliseconds - queueAgeMSecs;
            }
            await clientConnection.InitializeSseResponse(SubscriberId, remainingMSecs).ConfigureAwait(false);

            ActivateProcessing(clientConnection, lastEventId);

            return await clientConnection.CompletedTask;
        }

        /// <summary>
        /// Provides strongly-typed logging methods for server-sent events (SSE) operations and error handling.
        /// </summary>
        /// <remarks>
        /// Using these methods helps ensure consistent log formatting and improves performance by minimizing
        /// unnecessary string formatting when the log level is disabled.</remarks>
        /// <remarks>To sanitize log messages, use a properly configured <see cref="ILoggerProvider"/>.</remarks>
        public static partial class Log
        {
            [LoggerMessage(EventId = 20, Level = LogLevel.Information, Message = "Pushed Server Sent Event: {SseEvent}:{Id} -> {SubscriberId}")]
            public static partial void EventPushed(ILogger logger, string sseEvent, string id, string subscriberId);

            [LoggerMessage(EventId = 21, Level = LogLevel.Error, Message = "Error writing to SSE connection")]
            public static partial void SseWriteError(ILogger logger, Exception ex);

            [LoggerMessage(EventId = 22, Level = LogLevel.Error, Message = "Error flushing to SSE connection")]
            public static partial void SseFlushError(ILogger logger, Exception ex);

            [LoggerMessage(EventId = 23, Level = LogLevel.Error, Message = "Error processing SSE messages")]
            public static partial void ProcessSseMessagesError(ILogger logger, Exception ex);
        }
    }
}
