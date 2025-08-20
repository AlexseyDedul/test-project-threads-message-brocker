Очень простой in-memory message broker на чистом Java SE:

- Topics + consumer groups (pub/sub c группами — каждая группа получает свою копию сообщений).

- At-least-once доставка: ack() подтверждает; nack() перекидывает сообщение обратно в очередь.

- Visibility timeout: если обработчик не успел ack() за время X — сообщение автоматически возвращается в очередь (редоставка).

- Backpressure: очереди ограничены по capacity; publish кидает RejectedExecutionException при переполнении.

- Без внешних библиотек.