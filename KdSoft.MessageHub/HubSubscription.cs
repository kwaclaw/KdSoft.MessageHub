using System.Collections.Immutable;
using System.Net;
using System.Threading.Channels;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    public partial class HubSubscription<M>(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout, ILogger<HubSubscription<M>> logger, Channel<M>? channel = default):
        SubscriptionBase<M>(subscriberId, inactivityPeriod, isAbsoluteTimeout, channel) where M : ServerSentEvent
    {
        protected readonly ILogger<HubSubscription<M>> _logger = logger;

        int _isProcessing = 0;
        Task? _processingTask;

        protected int _eventId;
        protected ImmutableHashSet<HubConnection> _connections = [];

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
            bool keepPushing = true;

            // holds a snapshot of _connections
            var clientConnections = ImmutableHashSet<HubConnection>.Empty;

            while (_channel.Reader.TryRead(out var sse)) {
                if (sse.Event == HubConstants.CloseEvent) {
                    keepPushing = false;
                }

                string msg = sse.Event == HubConstants.KeepAliveEvent
                    ? ":\n\n"
                    : $"event:{sse.Event}\nid:{sse.Id}\ndata:{sse.Data}\n\n";

                bool callUsed = true;
                // we take a snapshot of the current connections, to iterate over
                clientConnections = _connections;
                foreach (var connection in clientConnections) {
                    if (callUsed) {
                        callUsed = false;
                        if (keepPushing && !_isAbsoluteTimeout) {
                            // update last used time stamp so we know that we need to send keep-alive messages
                            Used();
                        }
                    }

                    bool written;
                    try {
                        written = await connection.WriteAsync(msg);
                    }
                    catch (Exception ex) {
                        written = false;
                        Log.FailedWritingSse(_logger, ex);
                    }
                    if (!written) {
                        ImmutableInterlocked.Update(ref _connections, (connections) => connections.Remove(connection));
                    }
                }

                Log.EventPushed(_logger, string.IsNullOrWhiteSpace(sse.Event) ? "Untyped" : sse.Event, sse.Id ?? "", SubscriberId);
            }


            // we take a snapshot of the current connections
            clientConnections = _connections;
            foreach (var connection in clientConnections) {
                bool flushed;
                try {
                    flushed = await connection.FlushAsync();
                }
                catch (Exception ex) {
                    flushed = false;
                    Log.FailedFlushingSse(_logger, ex);
                }
                if (!flushed) {
                    ImmutableInterlocked.Update(ref _connections, (connections) => connections.Remove(connection));
                }
            }

            return keepPushing;
        }

        async Task ProcessMessages() {
            bool cancelled = false;
            try {
                while (await _channel.Reader.WaitToReadAsync().ConfigureAwait(false)) {
                    var queueClosed = !(await PushMessages().ConfigureAwait(false));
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

                // we take a snapshot of the current connections
                var clientConnections = _connections;
                foreach (var connection in clientConnections) {
                    connection.SetResult(!cancelled);
                }
                ImmutableInterlocked.Update(ref _connections, (connections) => connections.Except(clientConnections));
            }
        }

        void ActivateProcessing(HubConnection clientConnection) {
            ImmutableInterlocked.Update(ref _connections, (collection) => collection.Add(clientConnection));
            if (Interlocked.CompareExchange(ref _isProcessing, 1, 0) == 0) {
                _processingTask = ProcessMessages();
                _processingTask.ContinueWith((tsk) => {
                    if (tsk.IsFaulted) {
                        Log.FailedProcessingSse(_logger, tsk.Exception);
                    }
                }, TaskContinuationOptions.ExecuteSynchronously);
            }
        }

        /// <summary>
        /// Starts processing queued messages/events for the given <see cref="HubConnection"/> instance.
        /// </summary>
        /// <returns><c>true</c> when finished normally, <c>false</c> when cancelled.</returns>
        public async Task<bool> AddClientConnection(HubConnection clientConnection) {
            int remainingMSecs = 0;
            if (_inactivityPeriod > TimeSpan.Zero && IsAbsoluteTimeout) {
                var queueAgeMSecs = Environment.TickCount - TimeStamp;
                remainingMSecs = (int)_inactivityPeriod.TotalMilliseconds - queueAgeMSecs;
            }
            await clientConnection.InitializeSseResponse(SubscriberId, remainingMSecs).ConfigureAwait(false);

            ActivateProcessing(clientConnection);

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
            public static partial void FailedWritingSse(ILogger logger, Exception ex);

            [LoggerMessage(EventId = 22, Level = LogLevel.Error, Message = "Error flushing to SSE connection")]
            public static partial void FailedFlushingSse(ILogger logger, Exception ex);

            [LoggerMessage(EventId = 23, Level = LogLevel.Error, Message = "Error processing SSE messages")]
            public static partial void FailedProcessingSse(ILogger logger, Exception ex);
        }
    }
}
