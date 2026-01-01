using System.Collections.Concurrent;
using Microsoft.AspNetCore.Http;

namespace KdSoft.MessageHub
{
    public class HubConnection
    {
        readonly CancellationTokenSource _cancelTokenSource;
        readonly TaskCompletionSource<bool> _completedTask = new TaskCompletionSource<bool>();

        public HubConnection(CancellationTokenSource cancelTokenSource) {
            this._cancelTokenSource = cancelTokenSource;
        }

        public CancellationToken CancelToken => _cancelTokenSource.Token;
        public Task<bool> CompletedTask => _completedTask.Task;

        public bool CheckCancelled(ConcurrentDictionary<HubConnection, HttpResponse> connections) {
            var result = _cancelTokenSource.IsCancellationRequested;
            if (result && connections.TryRemove(this, out _)) {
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

        public void SetCancelled(ConcurrentDictionary<HubConnection, HttpResponse> connections) {
            if (connections.TryRemove(this, out _)) {
                try {
                    _cancelTokenSource.Cancel();
                    _cancelTokenSource.Dispose();
                }
                catch {
                    // ignore
                }
            }
            //_completedTask.TrySetCanceled();
            _completedTask.TrySetResult(false);
        }

        public void SetResult(bool complete, ConcurrentDictionary<HubConnection, HttpResponse> connections) {
            if (connections.TryRemove(this, out _)) {
                try {
                    _cancelTokenSource.Cancel();
                    _cancelTokenSource.Dispose();
                }
                catch {
                    // ignore
                }
            }
            _completedTask.TrySetResult(complete);
        }

        public void SetException(Exception ex, ConcurrentDictionary<HubConnection, HttpResponse> connections) {
            if (connections.TryRemove(this, out _)) {
                try {
                    _cancelTokenSource.Cancel();
                    _cancelTokenSource.Dispose();
                }
                catch {
                    // ignore
                }
            }
            _completedTask.TrySetException(ex);
        }

        public override bool Equals(object? obj) => _cancelTokenSource.Equals((obj as HubConnection)?._cancelTokenSource);
        public override int GetHashCode() => _cancelTokenSource.GetHashCode();
    }
}
