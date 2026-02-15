using KdSoft.MessageHub.Shared;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Net.Http.Headers;

namespace KdSoft.MessageHub
{
    public class HubConnection
    {
        readonly HttpResponse _response;
        readonly CancellationTokenSource _cancelTokenSource;
        readonly TaskCompletionSource<bool> _completedTask = new();

        public HubConnection(HttpResponse respone, CancellationToken connectionToken) {
            this._response = respone;
            this._cancelTokenSource = CancellationTokenSource.CreateLinkedTokenSource(connectionToken);
        }

        public HttpResponse Response => _response;
        public CancellationToken CancelToken => _cancelTokenSource.Token;
        public Task<bool> CompletedTask => _completedTask.Task;

        bool CheckCancelled() {
            var result = _cancelTokenSource.IsCancellationRequested;
            if (result) {
                try {
                    //_cancelTokenSource.Cancel();
                    _cancelTokenSource.Dispose();
                }
                catch {
                    // ignore
                }
                _completedTask.TrySetResult(false);
            }
            return result;
        }

        void SetCancelled() {
            try {
                _cancelTokenSource.Cancel();
                _cancelTokenSource.Dispose();
            }
            catch {
                // ignore
            }
            //_completedTask.TrySetCanceled();
            _completedTask.TrySetResult(false);
        }

        void SetException(Exception ex) {
            try {
                _cancelTokenSource.Cancel();
                _cancelTokenSource.Dispose();
            }
            catch {
                // ignore
            }
            _completedTask.TrySetException(ex);
        }

        /// <summary>
        /// Initializes the Server-Sent Events (SSE) response for a specified subscriber, setting the appropriate
        /// headers and sending the initial message.
        /// </summary>
        /// <remarks>This method disables response buffering to ensure real-time delivery of SSE messages.
        /// The initial message is sent directly to the subscriber without being queued, which allows the client to
        /// immediately receive its subscriber ID and any applicable timeout information.</remarks>
        /// <param name="subscriberId">The unique identifier for the subscriber to whom the SSE response is addressed.</param>
        /// <param name="remainingMSecs">The remaining time, in milliseconds, before the connection should time out. If greater than 500
        /// milliseconds, this value is included in the initial SSE message.</param>
        /// <returns>A task that represents the asynchronous operation of initializing the SSE response.</returns>
        public async Task InitializeSseResponse(string subscriberId, int remainingMSecs) {
            _response.ContentType = HubConstants.EventStreamHeaderValue;
            _response.Headers[HeaderNames.CacheControl] = "no-cache";
            _response.Headers[HeaderNames.Pragma] = "no-cache";
            //response.Headers[HeaderNames.Connection] = "keep-alive"; -- prohibited header in HTTP/2
            _response.Headers[HeaderNames.ContentEncoding] = "identity";

            // Make sure we disable all response buffering for SSE
            var responseBodyFeature = _response.HttpContext.Features.Get<IHttpResponseBodyFeature>();
            responseBodyFeature?.DisableBuffering();

            // we send the first message directly, we don't want to post to the message queue
            // before starting the WaitToReadAsync() loop

            var timeoutMSecs = "";
            if (remainingMSecs > 500) {
                timeoutMSecs = $"data:{remainingMSecs}\n";
            }
            string msg = $"event:{HubConstants.SubscriberIdEvent}\nid:-1\ndata:{subscriberId}\n{timeoutMSecs}\n";

            await _response.WriteAsync(msg, CancelToken).ConfigureAwait(false);
            await _response.Body.FlushAsync(CancelToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Asynchronously writes the specified message to the response stream.
        /// </summary>
        /// <remarks>If the operation is canceled before completion, the method returns false. Any
        /// exceptions that occur during the write operation are caught and handled, with the original exception being
        /// rethrown after internal processing.</remarks>
        /// <param name="msg">The message to write to the response stream. This value cannot be null or empty.</param>
        /// <returns>true if the message was successfully written; otherwise, false.</returns>
        public async Task<bool> WriteAsync(string msg) {
            if (CheckCancelled()) {
                return false;
            }
            try {
                await Response.WriteAsync(msg, CancelToken).ConfigureAwait(false);
                return true;
            }
            catch (OperationCanceledException) {
                SetCancelled();
                return false;
            }
            catch (Exception ex) {
                SetException(ex);
                throw;
            }
        }

        /// <summary>
        /// Asynchronously flushes any buffered response data to the client.
        /// </summary>
        /// <remarks>The operation checks for cancellation before attempting to flush. If the operation is
        /// canceled or an OperationCanceledException is thrown, the method returns false. Any other exceptions
        /// encountered during the flush are propagated to the caller.</remarks>
        /// <returns>true if the flush operation completes successfully; otherwise, false.</returns>
        public async Task<bool> FlushAsync() {
            if (CheckCancelled()) {
                return false;
            }
            try {
                await Response.Body.FlushAsync(CancelToken).ConfigureAwait(false);
                return true;
            }
            catch (OperationCanceledException) {
                SetCancelled();
                return false;
            }
            catch (Exception ex) {
                SetException(ex);
                throw;
            }
        }

        /// <summary>
        /// Sets the result of the associated task to indicate whether the operation completed successfully.
        /// </summary>
        /// <remarks>This method cancels any ongoing operations and disposes of the underlying
        /// cancellation token source. Any exceptions thrown during cancellation are ignored.</remarks>
        /// <param name="complete">true if the operation completed successfully; otherwise, false.</param>
        public void SetResult(bool complete) {
            try {
                _cancelTokenSource.Cancel();
                _cancelTokenSource.Dispose();
            }
            catch {
                // ignore
            }
            _completedTask.TrySetResult(complete);
        }

        public override bool Equals(object? obj) => _cancelTokenSource.Equals((obj as HubConnection)?._cancelTokenSource);
        public override int GetHashCode() => _cancelTokenSource.GetHashCode();
    }
}
