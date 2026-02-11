using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Net.ServerSentEvents;
using System.Text;
using System.Text.Json;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;

namespace KdSoft.MessageHub.Client
{
    public class MessageHubClient<P>
    {
        public const string DefaultHttpClientName = "MessageHubClient";

        readonly string _topic;
        readonly HubClientOptions _options;
        readonly IHttpClientFactory _httpFactory;
        readonly ILogger<MessageHubClient<P>> _logger;
        readonly ConcurrentDictionary<string, Action<P?>> _resolverMap = new();
        readonly ConcurrentDictionary<string, Func<P?, CancellationToken, Task<object?>>> _requestHandlerMap = new();
        readonly Lock _syncObj = new();

        CancellationTokenSource? _cts;
        int _correlationId = 0;

        public string HttpClientName { get; }

        public MessageHubClient(
            string topic,
            HubClientOptions options,
            IHttpClientFactory httpFactory,
            ILogger<MessageHubClient<P>> logger,
            string httpClientName = DefaultHttpClientName
        ) {
            this._topic = topic.Trim('/');
            this._options = options;
            this._httpFactory = httpFactory;
            this._logger = logger;
            this.HttpClientName = httpClientName;
        }

        enum HubEventType
        {
            Default,
            KeepAlive,
            Close,
            SubscriberId,
            Error
        }

        record struct ParsedEvent(HubEventType EventType, Message<P>? Message = null, string? SubscriberId = null, int? TimeoutMs = null, string? RawMessage = null);

        ParsedEvent ParseEvent(string eventType, ReadOnlySpan<byte> bytes) {
            try {
                switch (eventType) {
                    case HubConstants.KeepAliveEvent:
                        return new ParsedEvent(HubEventType.KeepAlive);
                    case HubConstants.CloseEvent:
                        return new ParsedEvent(HubEventType.Close);
                    case HubConstants.SubscriberIdEvent:
                        var eventData = Encoding.UTF8.GetString(bytes);
                        var (subscriberId, timeoutMsStr) = eventData?.Split('\n') switch {
                            [var subId] => (subId, null),
                            [var subId, var toMs] => (subId, toMs),
                            _ => (null, null)
                        };
                        if (int.TryParse(timeoutMsStr, out var timeoutMs)) {
                            return new ParsedEvent(HubEventType.SubscriberId, null, subscriberId, timeoutMs);
                        }
                        return new ParsedEvent(HubEventType.SubscriberId, null, subscriberId);
                    default:
                        var defaultMsg = JsonSerializer.Deserialize<Message<P>>(bytes, _options.SerializerOptions);
                        if (defaultMsg is null) {
                            _logger.LogWarning("Event data is empty {eventType}", eventType);
                        }
                        return new ParsedEvent(HubEventType.Default, defaultMsg);
                }
            }
            catch (JsonException) {
                return new ParsedEvent(HubEventType.Error, RawMessage: Encoding.UTF8.GetString(bytes));
            }
        }

        async Task ReadEvents(Stream stream, CancellationToken cancelToken) {
            await foreach (SseItem<ParsedEvent> item in SseParser.Create(stream, ParseEvent).EnumerateAsync(cancelToken)) {
                switch (item.Data.EventType) {
                    case HubEventType.KeepAlive:
                        // ignore
                        break;
                    case HubEventType.Close:
                        _cts?.Cancel();
                        break;
                    case HubEventType.SubscriberId:
                        if (string.IsNullOrEmpty(item.Data.SubscriberId)) {
                            _logger.LogError("Received empty subscriber id in SubscriberId event.");
                        }
                        else {
                            _options.SubscriberId = item.Data.SubscriberId;
                        }
                        break;
                    case HubEventType.Error:
                        _logger.LogError("JSON error in SSE event: {eventData}", item.Data.RawMessage);
                        break;
                    case HubEventType.Default:
                        try {
                            await HandleSseMessage(item.EventType, item.EventId, item.Data.Message, cancelToken).ConfigureAwait(false);
                        }
                        catch (Exception ex) {
                            _logger.LogError(ex, "Error handling SSE event '{eventType}' with id '{eventId}'", item.EventType, item.EventId);
                        }
                        break;
                    default:
                        break;
                }
                _logger.LogInformation("Event processed: {eventType} : {eventId}", item.EventType, item.EventId);
            }

            _logger.LogInformation("Event stream finished for subscriber: {subscriberId}", _options.SubscriberId);
        }

        public async Task<Task> Connect(bool reconnect, CancellationToken cancelToken) {
            var cts = CancellationTokenSource.CreateLinkedTokenSource(cancelToken);
            cts.Token.Register(() => {
                lock (_syncObj) {
                    try { cts.Dispose(); }
                    catch { }
                    this._cts = null;
                }
            });

            CancellationTokenSource? tempCts;
            lock (_syncObj) {
                if (this._cts is not null && !reconnect) {
                    throw new InvalidOperationException("Already Connected");
                }
                tempCts = this._cts;
                this._cts = cts;
            }

            tempCts?.Cancel();
            try { tempCts?.Dispose(); }
            catch { }

            using HttpRequestMessage sseRequest = new(HttpMethod.Get, new Uri(_options.BaseUrl, $"Subscribe/{_topic}"));
            sseRequest.Headers.Accept.ParseAdd("text/event-stream");

            var httpClient = _httpFactory.CreateClient(HttpClientName);

            // Do not dispose response at end of call, the returned stream must survive exit from the method call
            var response = await httpClient.SendAsync(sseRequest, HttpCompletionOption.ResponseHeadersRead, cts.Token).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            var stream = await response.Content.ReadAsStreamAsync(cts.Token).ConfigureAwait(false);

            var readTask = ReadEvents(stream, cts.Token);
            var eventTask = readTask.ContinueWith(rt => {
                lock (_syncObj) {
                    this._cts = null;
                }
                try { stream.Dispose(); }
                catch { }
                try { response.Dispose(); }
                catch { }
                try { cts.Dispose(); }
                catch { }

                if (rt.IsFaulted) {
                    _logger.LogError(rt.Exception, "Error in SSE read task");
                }
            });

            return eventTask;
        }

        Task<HttpResponseMessage> MakeCall(string subTopic, object? requestMessage, string? recipient, string? correlationId, CancellationToken cancelToken, bool post = false) {
            var message = new Message<object> {
                Correlation = string.IsNullOrEmpty(correlationId) ? null : new Correlation { Sender = _options.SubscriberId ?? "", Id = correlationId },
                Payload = requestMessage
            };

            subTopic = subTopic.Trim('/');
            var callTopic = string.IsNullOrEmpty(subTopic) ? _topic : $"{_topic}/{subTopic}";
            var query = string.IsNullOrEmpty(recipient) ? "" : $"?subscriberId={recipient}";
            var callUri = new Uri(_options.BaseUrl, $"{(post ? "Post" : "Send")}/{callTopic}{query}");

            var client = _httpFactory.CreateClient(HttpClientName);
            return client.PostAsync(callUri, JsonContent.Create(message), cancelToken);
        }

        async Task HandleSseMessage(string eventType, string? eventId, Message<P>? message, CancellationToken cancelToken) {
            var correlationId = message?.Correlation?.Id;
            var sender = message?.Correlation?.Sender;
            if ((correlationId is null) ^ (sender is null)) {
                _logger.LogError("Invalid correlation data for '{event}': '{correlationId}', '{sender}'", eventType, correlationId, sender);
                return;
            }

            if (correlationId is not null) {
                if (_resolverMap.TryRemove(correlationId, out var resolve)) {
                    resolve(message is null ? default(P) : message.Payload);
                    return;
                }
            }

            if (_requestHandlerMap.TryGetValue(eventType, out var method)) {
                object? result;
                try {
                    //TODO should we pass cancelToken?
                    result = await method(message is null ? default(P) : message.Payload, cancelToken);
                }
                catch (Exception ex) {
                    _logger.LogError(ex, "Error executing request method '{event}', it must not throw exceptions.", eventType);
                    return;
                }

                // check if the caller expects a return message/confirmation;
                // we assume this is the case when a non-empty correlation id is set
                if (correlationId is not null) {
                    try {
                        var response = await MakeCall(eventType, result, sender, correlationId, cancelToken).ConfigureAwait(false);
                        if (!response.IsSuccessStatusCode) {
                            _logger.LogError("Failed to send response for request event '{event}' with correlation id '{correlationId}': {statusCode}", eventType, correlationId, response.StatusCode);
                        }
                    }
                    catch (HttpRequestException hex) {
                        _logger.LogError(hex, "Error handling request event '{event}': Could not contact.", eventType);
                    }
                    catch (Exception ex) {
                        _logger.LogError(ex, "Error handling request event '{event}'", eventType);
                    }
                }

                return;
            }

            OnMessageReceived(message);
        }

        #region Outgoing Requests

        public async Task VoidCallAsync(string subtopic, object? requestMessage, string? recipient = null, bool post = false, CancellationToken cancelToken = default) {
            var httpResponse = await MakeCall(subtopic, requestMessage, recipient, null, cancelToken, post).ConfigureAwait(false);
            httpResponse.EnsureSuccessStatusCode();
        }

        public async Task<P?> ReturnCallAsync(string subtopic, object? requestMessage, string? recipient = null, bool post = false, CancellationToken cancelToken = default) {
            var tcs = new TaskCompletionSource<P?>();
            var correlationId = $"{_options.SubscriberId}:{Interlocked.Increment(ref _correlationId)}";

            Action<P?> resolve = result => {
                tcs.TrySetResult(result);
            };
            if (!_resolverMap.TryAdd(correlationId, resolve)) {
                _logger.LogError("Could not add resolver for correlation id '{correlationId}'", correlationId);
                throw new InvalidOperationException("Could not add resolver for return call.");
            }

            try {
                try {
                    using var response = await MakeCall(subtopic, requestMessage, recipient, correlationId, cancelToken, post).ConfigureAwait(false);
                    response.EnsureSuccessStatusCode();
                }
                catch (HttpRequestException hex) {
                    _logger.LogError(hex, "Could not contact server for call to subtopic '{subtopic}'", subtopic);
                    throw;
                }
                catch (Exception ex) {
                    _logger.LogError(ex, "Error calling server on subtopic '{subtopic}'", subtopic);
                    throw;
                }

                using var timeoutSource = new CancellationTokenSource(_options.ResponseTimeout);
                using var callCts = CancellationTokenSource.CreateLinkedTokenSource(cancelToken, timeoutSource.Token);
                callCts.Token.Register(() => {
                    tcs.TrySetCanceled();
                    if (timeoutSource.IsCancellationRequested) {
                        _logger.LogError("Timeout waiting for response from server on subtopic '{subtopic}'", subtopic);
                    }
                    else {
                        timeoutSource.Cancel(); // cancel the timeout if the main token was cancelled
                    }
                });

                return await tcs.Task.ConfigureAwait(false);
            }
            finally {
                _resolverMap.TryRemove(correlationId, out _);
            }
        }

        #endregion

        #region Incoming Requests

        public event Action<Message<P>?>? MessageReceived;

        protected virtual void OnMessageReceived(Message<P>? payload) {
            MessageReceived?.Invoke(payload);
        }

        public bool RegisterApi(string methodName, Func<P?, CancellationToken, Task<object?>> method) {
            if (string.IsNullOrWhiteSpace(methodName)) {
                throw new ArgumentException("Method name cannot be null or whitespace.", nameof(methodName));
            }
            if (method is null) {
                throw new ArgumentNullException(nameof(method));
            }
            return _requestHandlerMap.TryAdd(methodName, method);
        }

        public bool UnregisterApi(string methodName) {
            if (string.IsNullOrWhiteSpace(methodName)) {
                throw new ArgumentException("Method name cannot be null or whitespace.", nameof(methodName));
            }
            return _requestHandlerMap.TryRemove(methodName, out _);
        }

        #endregion
    }
}
