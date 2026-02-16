using System.Collections.Immutable;
using System.Net;
using System.Threading.Channels;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub
{
    public class HubSubscription<M>: SubscriptionBase<M> where M : ServerSentEvent
    {
        protected readonly ILogger<HubSubscription<M>> _logger;

        int _isProcessing = 0;
        Task? _processingTask;

        protected int _eventId;
        protected ImmutableHashSet<HubConnection> _connections = [];

        public HubSubscription(string subscriberId, TimeSpan inactivityPeriod, bool isAbsoluteTimeout, ILogger<HubSubscription<M>> logger, Channel<M>? channel = default)
            : base(subscriberId, inactivityPeriod, isAbsoluteTimeout, channel) {
            this._logger = logger;
        }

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
                        LogWritingSseError(_logger, ex);
                    }
                    if (!written) {
                        ImmutableInterlocked.Update(ref _connections, (connections) => connections.Remove(connection));
                    }
                }

                LogPushedEvent(_logger,
                    string.IsNullOrWhiteSpace(sse.Event) ? "Untyped" : WebUtility.UrlEncode(sse.Event),
                    WebUtility.UrlEncode(sse.Id ?? ""),
                    WebUtility.UrlEncode(SubscriberId),
                    default!
                );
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
                    LogFlushingSseError(_logger, ex);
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
                        LogProcessingSseError(_logger, tsk.Exception);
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

        #region Logging delegates

        static readonly Action<ILogger, string, string, string, Exception> LogPushedEvent = LoggerMessage.Define<string, string, string>(
            LogLevel.Information,
            new EventId(20),
            "Pushed Server Sent Event: {event}:{id} -> {subscriberId}");
        static readonly Action<ILogger, Exception> LogWritingSseError = LoggerMessage.Define(
            LogLevel.Error,
            new EventId(21),
            "Error writing to SSE connection");
        static readonly Action<ILogger, Exception> LogFlushingSseError = LoggerMessage.Define(
            LogLevel.Error,
            new EventId(22),
            "Error flushing SSE connection");
        static readonly Action<ILogger, Exception> LogProcessingSseError = LoggerMessage.Define(
            LogLevel.Error,
            new EventId(23),
            "Error processing SSE messages");

        #endregion

    }
}
