self.addEventListener('push', e => {
  const { from } = e.data.json();
  e.waitUntil(self.registration.showNotification(from + ' звонит', {
    body: 'Нажмите, чтобы ответить', tag: 'call', renotify: true, requireInteraction: true, vibrate: [800, 400, 800, 400, 800]
  }));
});
self.addEventListener('notificationclick', e => {
  e.notification.close();
  e.waitUntil(clients.matchAll({ type: 'window' }).then(w => w[0] ? w[0].focus() : clients.openWindow('/')));
});
