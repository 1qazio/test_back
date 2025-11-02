using System.Collections.Concurrent;
using UserEventProcessor.Models;

namespace UserEventProcessor.Services;

public class EventObservable : IObservable<UserEvent>
{
    private readonly object _locker = new();
    private readonly List<IObserver<UserEvent>> _observers = new();

    public IDisposable Subscribe(IObserver<UserEvent> observer)
    {
        if (observer == null) throw new ArgumentNullException(nameof(observer));
        lock (_locker)
        {
            _observers.Add(observer);
        }
        return new Unsubscriber(_observers, observer, _locker);
    }

    public void Publish(UserEvent evt)
    {
        List<IObserver<UserEvent>> snapshot;
        lock (_locker)
        {
            snapshot = _observers.ToList();
        }
        foreach (var o in snapshot)
        {
            try
            {
                o.OnNext(evt);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Observer OnNext error: {ex.Message}");
            }
        }
    }

    public void Error(Exception ex)
    {
        List<IObserver<UserEvent>> snapshot;
        lock (_locker)
        {
            snapshot = _observers.ToList();
        }
        foreach (var o in snapshot)
        {
            try { o.OnError(ex); } catch { }
        }
    }

    public void Complete()
    {
        List<IObserver<UserEvent>> snapshot;
        lock (_locker)
        {
            snapshot = _observers.ToList();
            _observers.Clear();
        }
        foreach (var o in snapshot)
        {
            try { o.OnCompleted(); } catch { }
        }
    }

    private class Unsubscriber : IDisposable
    {
        private readonly List<IObserver<UserEvent>> _observers;
        private readonly IObserver<UserEvent> _observer;
        private readonly object _locker;

        public Unsubscriber(List<IObserver<UserEvent>> observers, IObserver<UserEvent> observer, object locker)
        {
            _observers = observers;
            _observer = observer;
            _locker = locker;
        }

        public void Dispose()
        {
            lock (_locker)
            {
                if (_observer != null && _observers.Contains(_observer))
                    _observers.Remove(_observer);
            }
        }
    }
}
