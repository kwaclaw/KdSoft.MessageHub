using System.Collections.Concurrent;
using System.Net;
using System.Threading.Channels;
using KdSoft.MessageHub.Abstractions;
using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Logging;
using Microsoft.Net.Http.Headers;

namespace KdSoft.MessageHub
{
    public class HubSubscription<M>: SubscriptionBase<M> where M : ServerSentEvent
    {
        readonly Dictionary<string, TaskCompletionSource<string>> _pendingResponses;
        readonly object _syncObj = new();

        protected readonly ILogger<HubSubscription<M>> _logger;
        protected readonly ConcurrentDictionary<HubConnection, HttpResponse> _connections = new ConcurrentDictionary<HubConnection, HttpResponse>();

        int _isProcessing = 0;
        Task? _processingTask;

        protected int _eventId;

        public HubSubscription(string subscriberId, TimeSpan? inactivityPeriod, bool isAbsoluteTimeout, ILogger<HubSubscription<M>> logger, Channel<M>? channel = default)
            : base(subscriberId, inactivityPeriod, isAbsoluteTimeout, channel) {
            this._logger = logger;
            this._pendingResponses = new Dictionary<string, TaskCompletionSource<string>>();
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

        async Task<bool> PushMessages() {
            bool result = true;
            var clientConnections = _connections.Keys;

            while (_channel.Reader.TryRead(out var sse)) {
                if (sse.Event == HubConstants.CloseEvent) {
                    result = false;
                }
                else if (!_isAbsoluteTimeout) {
                    // updated last used time stamp so we know when to send keep-alive messages
                    Used();
                }

                string msg = sse.Event == HubConstants.KeepAliveEvent
                    ? ":\n\n"
                    : $"event:{sse.Event}\nid:{sse.Id}\ndata:{sse.Data}\n\n";

                foreach (var connection in clientConnections) {
                    if (!_connections.TryGetValue(connection, out var response)) {
                        continue;
                    }
                    if (connection.CheckCancelled(_connections)) {
                        continue;
                    }
                    try {
                        await response.WriteAsync(msg, connection.CancelToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) {
                        connection.SetCancelled(_connections);
                    }
                    catch (Exception ex) {
                        connection.SetException(ex, _connections);
                        _logger.LogError(ex, "Error writing to SSE connection");
                    }
                }

                _logger.LogInformation("Pushed Server Sent Event: {event}:{id} -> {SSEClientId}", WebUtility.UrlEncode(sse.Event), WebUtility.UrlEncode(sse.Id ?? ""), WebUtility.UrlEncode(SubscriberId));
            }

            foreach (var connection in clientConnections) {
                if (!_connections.TryGetValue(connection, out var response)) {
                    continue;
                }
                if (connection.CheckCancelled(_connections)) {
                    continue;
                }
                try {
                    await response.Body.FlushAsync(connection.CancelToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) {
                    connection.SetCancelled(_connections);
                }
                catch (Exception ex) {
                    connection.SetException(ex, _connections);
                    _logger.LogError(ex, "Error flushing SSE connection");
                }
            }

            return result;
        }

        async Task InitializeSseResponse(HttpResponse response, CancellationToken cancelToken) {
            response.ContentType = HubConstants.EventStreamHeaderValue;
            response.Headers[HeaderNames.CacheControl] = "no-cache";
            response.Headers[HeaderNames.Pragma] = "no-cache";
            //response.Headers[HeaderNames.Connection] = "keep-alive";
            response.Headers[HeaderNames.ContentEncoding] = "identity";

            // Make sure we disable all response buffering for SSE
            //Microsoft.AspNetCore.Http.Features.IHttpResponseFeature.
            var responseBodyFeature = response.HttpContext.Features.Get<IHttpResponseBodyFeature>();
            responseBodyFeature?.DisableBuffering();

            // we send the first message directly, we don't want to post to the message queue
            // before starting the WaitToReadAsync() loop

            var timeoutMSecs = "";
            if (_inactivityPeriod.HasValue) {
                var queueAgeMSecs = Environment.TickCount - TimeStamp;
                var remainingMSecs = (int)_inactivityPeriod.Value.TotalMilliseconds - queueAgeMSecs;
                // don't bother if only a small time is remaining
                if (remainingMSecs > 1000) {
                    timeoutMSecs = $"data:{remainingMSecs}\n";
                }
            }
            string msg = $"event:{HubConstants.ClientIdEvent}\nid:-1\ndata:{SubscriberId}\n{timeoutMSecs}\n";

            await response.WriteAsync(msg, cancelToken).ConfigureAwait(false);
            await response.Body.FlushAsync(cancelToken).ConfigureAwait(false);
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

                var clientConnections = _connections.Keys;
                foreach (var connection in clientConnections) {
                    connection.SetResult(!cancelled, _connections);
                }
            }
        }

        void ActivateProcessing(HubConnection clientConnection, HttpResponse response) {
            _connections.TryAdd(clientConnection, response);
            if (Interlocked.CompareExchange(ref _isProcessing, 1, 0) == 0) {
                _processingTask = ProcessMessages();
                _processingTask.ContinueWith((tsk) => {
                    if (tsk.IsFaulted) {
                        _logger.LogError(tsk.Exception, "Error processing SSE messages");
                    }
                }, TaskContinuationOptions.ExecuteSynchronously);
            }
        }

        /// <summary>
        /// Starts processing queued messages/events for the given HttpResponse instance.
        /// </summary>
        /// <param name="response"><see cref="HttpResponse"/> instance to write to.</param>
        /// <param name="connectionToken"><see cref="CancellationToken"/> for new response/connection.</param>
        /// <returns><c>true</c> when finished normally, <c>false</c> when cancelled.</returns>
        public async Task<bool> AddClientConnection(HttpResponse response, CancellationToken connectionToken) {
            var connectionTokenSource = CancellationTokenSource.CreateLinkedTokenSource(connectionToken);
            await InitializeSseResponse(response, connectionTokenSource.Token).ConfigureAwait(false);

            var clientConnection = new HubConnection(connectionTokenSource);
            ActivateProcessing(clientConnection, response);

            return await clientConnection.CompletedTask;
        }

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
    }
}
