using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Net.ServerSentEvents;
using System.Text;
using System.Text.Json;
using KdSoft.MessageHub.Shared;
using Microsoft.Extensions.Logging;
using Polly;
using Polly.Retry;

namespace KdSoft.MessageHub.Client
{
    public partial class MessageHubClient<P>
    {
        public const string DefaultHttpClientName = "MessageHubClient";

        static readonly HttpStatusCode[] _retryCodes = [ HttpStatusCode.InternalServerError, HttpStatusCode.BadGateway, HttpStatusCode.ServiceUnavailable,
                HttpStatusCode.GatewayTimeout, HttpStatusCode.TooManyRequests, HttpStatusCode.RequestTimeout ];

        readonly string _topic;
        readonly HubClientOptions _options;
        readonly IHttpClientFactory _httpFactory;
        readonly ILogger<MessageHubClient<P>> _logger;
        readonly ConcurrentDictionary<string, Action<P?>> _resolverMap = new();
        readonly ConcurrentDictionary<string, Func<P?, CancellationToken, Task<object?>>> _requestHandlerMap = new();
        readonly ResiliencePipeline<RetryInfo> _resiliencePipeline;

        int _correlationId = 0;

        public MessageHubClient(
            string topic,
            HubClientOptions options,
            IHttpClientFactory httpFactory,
            ILogger<MessageHubClient<P>> logger,
            string httpClientName = MessageHubClient<P>.DefaultHttpClientName
        ) {
            HttpClientName = httpClientName;
            this._topic = topic.Trim('/');
            this._options = options;
            this._httpFactory = httpFactory;
            this._logger = logger;

            _resiliencePipeline = new ResiliencePipelineBuilder<RetryInfo>()
                .AddRetry(new RetryStrategyOptions<RetryInfo> {
                    ShouldHandle = (opts) => {
                        var result = false;
                        if (opts.Outcome.Exception is HttpRequestException hex) {
                            if (hex.StatusCode != null && _retryCodes.Contains(hex.StatusCode.Value)) {
                                result = true;
                            }
                        }
                        return new ValueTask<bool>(result);
                    },
                    BackoffType = DelayBackoffType.Exponential,
                    UseJitter = true,
                    MaxRetryAttempts = int.MaxValue,
                    Delay = TimeSpan.FromSeconds(2),
                    MaxDelay = TimeSpan.FromSeconds(60),
                    DelayGenerator = (delayArgs) => {
                        return ValueTask.FromResult(delayArgs.Outcome.Result?.ReconnectionInterval);
                    },
                }).Build();
        }

        public string Topic => _topic;

        public string? SubscriberId => _options.SubscriberId;

        public Uri BaseUrl => _options.BaseUrl;

        public string HttpClientName { get; }

        enum HubEventType
        {
            Default,
            KeepAlive,
            Close,
            SubscriberId,
            Error
        }

        class RetryInfo
        {
            public string? LastEventId { get; set; }
            public TimeSpan ReconnectionInterval { get; set; } = TimeSpan.FromSeconds(3); // Default SSE retry
            public TimeSpan? SubscriptionTimeout { get; set; }
        }

        record struct ParsedEvent(
            HubEventType EventType,
            Message<P>? Message = null,
            string? SubscriberId = null,
            int? SubscriptionTimeoutMs = null,
            string? RawMessage = null
        );

        ParsedEvent ParseEvent(string eventType, ReadOnlySpan<byte> bytes) {
            try {
                switch (eventType) {
                    case HubConstants.KeepAliveEvent:
                        return new ParsedEvent(HubEventType.KeepAlive);
                    case HubConstants.CloseEvent:
                        return new ParsedEvent(HubEventType.Close);
                    case HubConstants.SubscriberIdEvent:
                        var eventData = Encoding.UTF8.GetString(bytes);
                        var (subscriberId, subTimeoutMsStr) = eventData?.Split('\n') switch {
                            [var subId] => (subId, null),
                            [var subId, var subToMs] => (subId, subToMs),
                            _ => (null, null)
                        };
                        if (int.TryParse(subTimeoutMsStr, out var subTimeoutMs)) {
                            return new ParsedEvent(HubEventType.SubscriberId, null, subscriberId, subTimeoutMs);
                        }
                        return new ParsedEvent(HubEventType.SubscriberId, null, subscriberId);
                    default:
                        var defaultMsg = JsonSerializer.Deserialize<Message<P>>(bytes, _options.SerializerOptions);
                        if (defaultMsg is null) {
                            Log.EventDataEmpty(_logger, eventType);
                        }
                        return new ParsedEvent(HubEventType.Default, defaultMsg);
                }
            }
            catch (JsonException) {
                return new ParsedEvent(HubEventType.Error, RawMessage: Encoding.UTF8.GetString(bytes));
            }
        }

        async Task ReadEvents(Stream stream, RetryInfo retryInfo, CancellationTokenSource cts) {
            try {
                await foreach (var item in SseParser.Create(stream, ParseEvent).EnumerateAsync(cts.Token)) {
                    retryInfo.LastEventId = item.EventId;
                    if (item.ReconnectionInterval != null) {
                        retryInfo.ReconnectionInterval = item.ReconnectionInterval.Value;
                    }

                    switch (item.Data.EventType) {
                        case HubEventType.KeepAlive:
                            // ignore
                            break;
                        case HubEventType.Close:
                            cts.Cancel();
                            break;
                        case HubEventType.SubscriberId:
                            if (string.IsNullOrEmpty(item.Data.SubscriberId)) {
                                Log.EventSubscriberIdEmpty(_logger);
                            }
                            else {
                                _options.SubscriberId = item.Data.SubscriberId;
                            }
                            if (item.Data.SubscriptionTimeoutMs != null) {
                                retryInfo.SubscriptionTimeout = TimeSpan.FromMilliseconds(item.Data.SubscriptionTimeoutMs.Value);
                            }
                            break;
                        case HubEventType.Error:
                            Log.EventJsonError(_logger, item.Data.RawMessage);
                            break;
                        case HubEventType.Default:
                            try {
                                await HandleSseMessage(item.EventType, item.EventId, item.Data.Message, cts.Token).ConfigureAwait(false);
                            }
                            catch (Exception ex) {
                                Log.EventHandlingError(_logger, ex, item.EventType, item.EventId);
                            }
                            break;
                        default:
                            break;
                    }

                    Log.EventProcessed(_logger, item.EventType, item.EventId);
                }
            }
            finally {
                Log.EventStreamFinished(_logger, _options.SubscriberId);
            }
        }

        async Task ProcessEventStream(RetryInfo retryInfo, CancellationTokenSource cts) {
            using HttpRequestMessage sseRequest = new(HttpMethod.Get, new Uri(_options.BaseUrl, $"Subscribe/{_topic}"));
            sseRequest.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
            if (_options.SubscriberId is not null) {
                sseRequest.Headers.TryAddWithoutValidation(HubConstants.SubscriberIdHeader, _options.SubscriberId);
            }
            if (retryInfo.LastEventId is not null) {
                sseRequest.Headers.TryAddWithoutValidation(HubConstants.LastEventIdHeader, retryInfo.LastEventId);
            }

            var httpClient = _httpFactory.CreateClient(HttpClientName);
            // Do not dispose response at end of call, the returned stream must survive exit from the method call
            using var response = await httpClient.SendAsync(sseRequest, HttpCompletionOption.ResponseHeadersRead, cts.Token).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();

            using var stream = await response.Content.ReadAsStreamAsync(cts.Token).ConfigureAwait(false);
            await ReadEvents(stream, retryInfo, cts).ConfigureAwait(false);

            Debug.Assert(cts.IsCancellationRequested, "Event stream processing ended without cancellation, this should not happen.");
        }

        /// <summary>
        /// Connects to the message hub and starts processing incoming events.
        /// </summary>
        /// <remarks>Do not call concurrently with itself, cancel or wait for the previous call to complete before invoking again.</remarks>
        /// <param name="lastEventId">The ID of the last event received, used to resume the event stream.</param>
        /// <param name="cancelToken">Cancellation token to cancel the connection.</param>
        /// <returns>A Task that terminates when the connection is closed.</returns>
        /// <exception cref="InvalidOperationException"></exception>
        public async Task<string?> StartAsync(string? lastEventId, CancellationToken cancelToken) {
            var retryInfo = new RetryInfo { LastEventId = lastEventId };

            try {
                _ = await _resiliencePipeline.ExecuteAsync(async ct => {
                    using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    await ProcessEventStream(retryInfo, cts).ConfigureAwait(false);
                    return retryInfo;
                }, cancelToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException cex) {
                if (cancelToken.IsCancellationRequested) {
                    // ignore explicit cancellation through Disconnect() or cancellation of the main token,
                    // we expect this to happen when the connection is closed
                }
                else {
                    Log.SseReadError(_logger, cex);
                    throw;
                }
            }
            catch (Exception ex) {
                Log.SseReadError(_logger, ex);
                throw;
            }

            return retryInfo.LastEventId;
        }

        Task<HttpResponseMessage> MakeCall(string subTopic, object? requestMessage, string? recipient, string? correlationId, CancellationToken cancelToken, bool post = false) {
            var message = new Message<object> {
                Correlation = string.IsNullOrEmpty(correlationId) ? null : new Correlation { Sender = _options.SubscriberId ?? "", Id = correlationId },
                Payload = requestMessage
            };

            subTopic = subTopic.Trim('/');
            var callTopic = string.IsNullOrEmpty(subTopic) ? _topic : $"{_topic}/{subTopic}";
            //var query = string.IsNullOrEmpty(recipient) ? "" : $"?recipientId={recipient}";
            //var callUri = new Uri(_options.BaseUrl, $"{(post ? "Post" : "Send")}/{callTopic}{query}");
            var callUri = new Uri(_options.BaseUrl, $"{(post ? "Post" : "Send")}/{callTopic}");
            var request = new HttpRequestMessage(HttpMethod.Post, callUri);
            if (!string.IsNullOrEmpty(recipient)) {
                request.Headers.TryAddWithoutValidation(HubConstants.RecipientIdHeader, recipient);
            }
            request.Content = JsonContent.Create(message, options: _options.SerializerOptions);

            var client = _httpFactory.CreateClient(HttpClientName);
            return client.SendAsync(request, cancelToken);
        }

        async Task HandleSseMessage(string eventType, string? eventId, Message<P>? message, CancellationToken cancelToken) {
            var correlationId = message?.Correlation?.Id;
            var sender = message?.Correlation?.Sender;
            if ((correlationId is null) ^ (sender is null)) {
                Log.InvalidCorrelationData(_logger, eventType, eventId, correlationId, sender);
                return;
            }

            if (correlationId is not null) {
                if (_resolverMap.TryRemove(correlationId, out var resolve)) {
                    resolve(message is null ? default : message.Payload);
                    return;
                }
            }

            if (_requestHandlerMap.TryGetValue(eventType, out var method)) {
                object? result;
                try {
                    result = await method(message is null ? default : message.Payload, cancelToken);
                }
                catch (Exception ex) {
                    Log.ExecuteSseRequestError(_logger, ex, eventType);
                    return;
                }

                // check if the caller expects a return message/confirmation;
                // we assume this is the case when a non-empty correlation id is set
                if (correlationId is not null) {
                    try {
                        var response = await MakeCall(eventType, result, sender, correlationId, cancelToken).ConfigureAwait(false);
                        if (!response.IsSuccessStatusCode) {
                            Log.SseResponseCallError(_logger, eventType, correlationId, response.StatusCode);
                        }
                    }
                    catch (HttpRequestException hex) {
                        Log.SendSseResponseHttpError(_logger, hex, eventType);
                    }
                    catch (Exception ex) {
                        Log.SendSseResponseError(_logger, ex, eventType);
                    }
                }

                return;
            }

            OnMessageReceived(eventType, message);
        }

        #region Outgoing Requests

        /// <summary>
        /// Sends a request message without expecting a response.
        /// </summary>
        /// <param name="subtopic">The subtopic to send the request to.</param>
        /// <param name="requestMessage">The request message to send.</param>
        /// <param name="recipient">Optional recipient identifier (subscriber id).</param>
        /// <param name="post">Indicates whether to use the <see cref="HubController.Post"/> endpoint instead of <see cref="HubController.Send"/>.</param>
        /// <param name="cancelToken">Cancellation token to cancel the request.</param>
        /// <exception cref="HttpRequestException"></exception>
        /// <exception cref="TaskCanceledException">Thrown if the request is cancelled.</exception>
        public async Task VoidCallAsync(string subtopic, object? requestMessage, string? recipient = null, bool post = false, CancellationToken cancelToken = default) {
            var httpResponse = await MakeCall(subtopic, requestMessage, recipient, null, cancelToken, post).ConfigureAwait(false);
            httpResponse.EnsureSuccessStatusCode();
        }

        /// <summary>
        /// Sends a request message and awaits a response from the server.
        /// The server must respond with a message containing a correlation id that matches the one generated for this call.
        /// </summary>
        /// <param name="subtopic">The subtopic to send the request to.</param>
        /// <param name="requestMessage">The request message to send.</param>
        /// <param name="recipient">Optional recipient identifier (subscriber id).</param>
        /// <param name="post">Indicates whether to use the <see cref="HubController.Post"/> endpoint instead of <see cref="HubController.Send"/>.</param>
        /// <param name="cancelToken">Cancellation token to cancel the request.</param>
        /// <returns>The response message from the server, or null if no response is expected.</returns>
        /// <exception cref="InvalidOperationException"></exception>
        /// <exception cref="HttpRequestException"></exception>
        /// <exception cref="TaskCanceledException">Thrown if the request is cancelled or times out after a duration of <see cref="HubClientOptions.ResponseTimeout"/>.</exception>
        public async Task<P?> ReturnCallAsync(string subtopic, object? requestMessage, string? recipient = null, bool post = false, CancellationToken cancelToken = default) {
            var tcs = new TaskCompletionSource<P?>();
            var correlationId = $"{_options.SubscriberId}:{Interlocked.Increment(ref _correlationId)}";

            void resolve(P? result) {
                tcs.TrySetResult(result);
            }
            if (!_resolverMap.TryAdd(correlationId, resolve)) {
                Log.AddResolverError(_logger, correlationId);
                throw new InvalidOperationException("Could not add resolver for return call.");
            }

            try {
                try {
                    using var response = await MakeCall(subtopic, requestMessage, recipient, correlationId, cancelToken, post).ConfigureAwait(false);
                    response.EnsureSuccessStatusCode();
                }
                catch (HttpRequestException hex) {
                    Log.TopicCallHttpError(_logger, hex, subtopic);
                    throw;
                }
                catch (Exception ex) {
                    Log.TopicCallError(_logger, ex, subtopic);
                    throw;
                }

                using var timeoutSource = new CancellationTokenSource(_options.ResponseTimeout);
                using var callCts = CancellationTokenSource.CreateLinkedTokenSource(cancelToken, timeoutSource.Token);
                callCts.Token.Register(() => {
                    tcs.TrySetCanceled();
                    if (timeoutSource.IsCancellationRequested) {
                        Log.TopicResponseTimeout(_logger, subtopic);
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

        /// <summary>
        /// Occurs when an untyped Server Sent Event message is received.
        /// </summary>
        /// <remarks>Subscribe to this event to handle incoming messages. The event handler receives a
        /// nullable <see cref="Message{P}"/> instance, which may be <see langword="null"/> if no message is
        /// available.</remarks>
        public event Action<string, Message<P>?>? MessageReceived;

        /// <summary>
        /// Raises the MessageReceived event to notify subscribers when an untyped Server Sent Event message is received.
        /// </summary>
        /// <remarks>Override this method in a derived class to provide custom handling or additional
        /// processing when a message is received. By default, this method invokes the MessageReceived event with the
        /// specified payload.</remarks>
        /// <param name="subtopic">The subtopic associated with the received message.</param>
        /// <param name="payload">The message payload to deliver to subscribers. This value can be null if no message is available.</param>
        protected virtual void OnMessageReceived(string subtopic, Message<P>? payload) {
            MessageReceived?.Invoke(subtopic, payload);
        }

        /// <summary>
        /// Registers an API method with the specified name and delegate to handle requests dynamically.
        /// </summary>
        /// <remarks>Use this method to add new API methods at runtime, enabling flexible request handling
        /// based on method names. If a method with the same name is already registered, this method does not overwrite
        /// the existing registration.</remarks>
        /// <param name="methodName">The name of the API method to register. Leading or trailing whitespace will be ignored and trimmed.</param>
        /// <param name="method">A delegate that processes requests for the specified API method. The delegate accepts an optional parameter
        /// of type P and a CancellationToken, and returns a Task that produces the result as an object.</param>
        /// <returns>true if the API method was successfully registered; otherwise, false.</returns>
        /// <exception cref="ArgumentNullException">Thrown if method is null.</exception>
        public bool RegisterApi(string methodName, Func<P?, CancellationToken, Task<object?>> method) {
            ArgumentNullException.ThrowIfNull(method);
            methodName = methodName?.Trim() ?? "";
            return _requestHandlerMap.TryAdd(methodName, method);
        }

        /// <summary>
        /// Unregisters the API method with the specified name, if it exists.
        /// </summary>
        /// <param name="methodName">The name of the API method to unregister. Leading or trailing whitespace will be ignored and trimmed.</param>
        /// <returns>true if the API method was successfully unregistered; otherwise, false.</returns>
        public bool UnregisterApi(string methodName) {
            methodName = methodName?.Trim() ?? "";
            return _requestHandlerMap.TryRemove(methodName, out _);
        }

        /// <summary>
        /// Returns an enumerator that iterates through the registered API handlers.
        /// </summary>
        public IEnumerator<KeyValuePair<string, Func<P?, CancellationToken, Task<object?>>>> GetApis() {
            return _requestHandlerMap.GetEnumerator();
        }

        /// <summary>
        /// Determines whether an API method with the specified name exists.
        /// </summary>
        /// <param name="methodName">The name of the API method to check for existence. Leading or trailing whitespace will be ignored and trimmed.</param>
        /// <returns>true if the API method exists; otherwise, false.</returns>
        public bool HasApi(string methodName) {
            methodName = methodName?.Trim() ?? "";
            return _requestHandlerMap.ContainsKey(methodName);
        }

        /// <summary>
        /// Removes all API request handlers from the collection.
        /// </summary>
        public void ClearApis() {
            _requestHandlerMap.Clear();
        }

        #endregion

        /// <summary>
        /// Provides structured logging methods for server-sent event (SSE) client operations, enabling consistent and
        /// detailed event tracking and error reporting.
        /// </summary>
        /// <remarks>
        /// Using these methods helps ensure consistent log formatting and improves performance by minimizing
        /// unnecessary string formatting when the log level is disabled.</remarks>
        /// <remarks>To sanitize log messages, use a properly configured <see cref="ILoggerProvider"/>.</remarks>
        public static partial class Log
        {
            [LoggerMessage(EventId = 30, Level = LogLevel.Warning, Message = "Event data is empty {EventType}")]
            public static partial void EventDataEmpty(ILogger logger, string eventType);

            [LoggerMessage(EventId = 31, Level = LogLevel.Error, Message = "Received empty subscriber id in SubscriberId event.")]
            public static partial void EventSubscriberIdEmpty(ILogger logger);

            [LoggerMessage(EventId = 32, Level = LogLevel.Error, Message = "JSON error in SSE event: {EventData}")]
            public static partial void EventJsonError(ILogger logger, string? eventData);

            [LoggerMessage(EventId = 33, Level = LogLevel.Error, Message = "Error handling SSE event '{EventType}' with id '{EventId}'")]
            public static partial void EventHandlingError(ILogger logger, Exception ex, string eventType, string? eventId);

            [LoggerMessage(EventId = 34, Level = LogLevel.Information, Message = "Event processed: {EventType}-{EventId}")]
            public static partial void EventProcessed(ILogger logger, string eventType, string? eventId);

            [LoggerMessage(EventId = 35, Level = LogLevel.Information, Message = "Event stream finished for subscriber: {SubscriberId}")]
            public static partial void EventStreamFinished(ILogger logger, string? subscriberId);

            [LoggerMessage(EventId = 36, Level = LogLevel.Error, Message = "Error in SSE read task")]
            public static partial void SseReadError(ILogger logger, Exception ex);

            [LoggerMessage(EventId = 37, Level = LogLevel.Error, Message = "Invalid correlation data for '{EventType}-{EventId}': '{CorrelationId}', '{Sender}'")]
            public static partial void InvalidCorrelationData(ILogger logger, string eventType, string? eventId, string? correlationId, string? sender);

            [LoggerMessage(EventId = 38, Level = LogLevel.Error, Message = "Error executing request method '{EventType}', it must not throw exceptions.")]
            public static partial void ExecuteSseRequestError(ILogger logger, Exception ex, string eventType);

            [LoggerMessage(EventId = 39, Level = LogLevel.Error,
                Message = "Error in response call for request '{EventType}' with correlation id '{CorrelationId}': {StatusCode}")]
            public static partial void SseResponseCallError(ILogger logger, string eventType, string? correlationId, HttpStatusCode statusCode);

            [LoggerMessage(EventId = 40, Level = LogLevel.Error, Message = "Error sending response to '{EventType}': Could not contact.")]
            public static partial void SendSseResponseHttpError(ILogger logger, HttpRequestException ex, string eventType);

            [LoggerMessage(EventId = 41, Level = LogLevel.Error, Message = "Error sending response to '{EventType}'")]
            public static partial void SendSseResponseError(ILogger logger, Exception ex, string eventType);

            [LoggerMessage(EventId = 42, Level = LogLevel.Error, Message = "Could not add resolver for correlation id '{CorrelationId}'")]
            public static partial void AddResolverError(ILogger logger, string? correlationId);

            [LoggerMessage(EventId = 43, Level = LogLevel.Error, Message = "Error making call to '{Subtopic}': Could not contact.")]
            public static partial void TopicCallHttpError(ILogger logger, HttpRequestException ex, string subtopic);

            [LoggerMessage(EventId = 44, Level = LogLevel.Error, Message = "Error making call to '{Subtopic}'")]
            public static partial void TopicCallError(ILogger logger, Exception ex, string subtopic);

            [LoggerMessage(EventId = 45, Level = LogLevel.Error, Message = "Timeout waiting for response from server on subtopic '{Subtopic}'")]
            public static partial void TopicResponseTimeout(ILogger logger, string subtopic);
        }
    }
}
