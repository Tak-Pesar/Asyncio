<h1 align = 'center'>
  Asyncio Messaging
</h1>

<p align = 'center'>
  Native asynchronous clients for NATS , MQTT , RabbitMQ and Kafka written in pure PHP
</p>

* * *

## 🧩 Overview

Every client in `Tak\Asyncio\Messaging` speaks the wire protocol of its broker by itself , on top of `Socket\Connector` and `Socket\Connection`

| Broker | Class | Schemes | Protocol |
|------------|------------|------------|------------|
| NATS | `Messaging\Nats` | `nats://` , `tls://` , `natss://` | NATS client protocol with headers , JetStream through its API |
| MQTT | `Messaging\Mqtt` | `mqtt://` , `mqtts://` | MQTT 5.0 and 3.1.1 |
| RabbitMQ | `Messaging\Amqp` | `amqp://` , `amqps://` | AMQP 0-9-1 with the RabbitMQ extensions |
| Kafka | `Messaging\Kafka` | `kafka://` , `kafkas://` | Kafka binary protocol with record batches of format 2 |

- No `ext-amqp` , `ext-rdkafka` , `ext-mosquitto` or Composer package is used
- All four implement `Messaging\Client` , so code that only publishes and subscribes does not care which broker is behind it
- The same code runs on **Revolt** and on **Swoole**

* * *

## 🤝 One interface

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Messaging\Message;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Messaging\connect;

async(function() : void {
    $client = connect('nats://127.0.0.1:4222');
    $client->subscribe('orders.created',function(Message $message) : void {
        echo $message->topic , ' ' , $message->body , PHP_EOL;
        $message->ack();
    });
    $client->publish('orders.created',json_encode(['id'=>7]),['trace'=>'abc']);
});

Loop::run();
```

`client($dsn,...$options)` picks the class from the scheme , `connect($dsn,...$options)` also connects. Options are the named constructor arguments of that class

| Method | Meaning |
|------------|------------|
| `connect()` | Connects , authenticates and returns the client |
| `publish($topic,$body,$headers)` | Publishes one message , what it returns depends on the broker |
| `subscribe($topic,$handler)` | Returns a `Subscription` , with a handler the messages are delivered to it in a task |
| `on($event,$listener)` | `error` , `close` , and per client `disconnect` , `reconnect` and more |
| `isConnected()` , `getStats()` , `close()` | State , counters and a clean shutdown |

### Messages and subscriptions

```php
$subscription = $client->subscribe('jobs');

$message = $subscription->receive(timeout : 5);

foreach($subscription->fetch(10,timeout : 1) as $message){
    $message->ack();
}

foreach($subscription as $message){
    try {
        handle($message->json());
        $message->ack();
    } catch(\Throwable $error){
        $message->nack(requeue : true);
    }
}

$subscription->consume(fn(Message $message) : null => handle($message),concurrency : 8);

$subscription->cancel();
```

- `Message` : `topic` , `body` , `headers` , `key` , `id` , `replyTo` , `redelivered` , `header($name)` , `attribute($name)` , `json()` , `ack()` , `nack($requeue)` , `reject()` , `progress()` , `reply($body)` , `needsAck()` , `isSettled()`
- `Subscription` : `receive($timeout)` throws `TimeoutError` when nothing arrived and returns `null` once the subscription is closed , `tryReceive()` , `fetch($count,$timeout)` returns what arrived in time , `consume($handler,$concurrency)` , `count()` , `clear()` , `cancel()` , `isActive()` , `getStats()`
- A subscription keeps at most `capacity` messages , `1024` by default. When it is full the client stops reading from the connection until the consumer catches up , so a slow consumer slows the broker down instead of filling the memory. A subscription that is not read therefore stalls the other subscriptions of the same connection , read it , give it a handler or open it with `drop : true` where the client supports that , which drops the newest messages instead and counts them
- Errors are `Messaging\MessagingError` with the code of the broker and a `retryable` flag , a closed client throws `Errors\ClosedError`

### Reconnecting

NATS , MQTT and AMQP keep one connection and reconnect by themselves with exponential backoff between `reconnectDelay` and `maxReconnectDelay` , at most `maxReconnects` times ( `-1` is forever ) , over every server that was given

- Subscriptions are restored after a reconnect , the events `disconnect` and `reconnect` tell when
- `reconnect : false` turns that off , the client then closes with the error
- What happens to messages that were in flight differs per broker and is described below

* * *

## 🟢 NATS

```php
use Tak\Asyncio\Messaging\Nats;

$nats = (new Nats('nats://user:secret@10.0.0.1:4222,10.0.0.2:4222',name : 'billing'))->connect();

$nats->subscribe('orders.*',fn(Message $message) : null => handle($message));

$nats->subscribe('jobs',fn(Message $message) : null => work($message),queue : 'workers');

$nats->subscribe('time',fn(Message $message) : null => $message->reply(date('c')));

echo $nats->request('time',timeout : 2)->body , PHP_EOL;

$nats->publish('orders.created','payload',['Trace'=>'abc']);

$nats->flush();
```

- Wildcards `*` and `>` , queue groups , headers , request and reply with one shared inbox , `503` no responders , `max` messages per subscription
- Authentication with user and password or a token , in the address or as options , TLS with `tls://` or the `tls` option , also when the server asks for it
- The servers the cluster announces are added to the list unless `discover : false` , a server that enters lame duck mode is reported with the event `lameduck`
- `publish()` buffers and returns at once , `flush()` waits until the server has seen everything , the buffer is bounded by `bufferSize` and publishing waits while it is full
- While disconnected publishes are kept in that buffer and sent after the reconnect , a publish that does not fit into it any more throws a retryable `MessagingError`
- `pingInterval` and `maxPings` detect a silent server , `drain()` unsubscribes , flushes what was published and closes

### JetStream

```php
$js = $nats->jetstream();

$js->createStream('ORDERS',['orders.>'],['storage'=>'file','max_msgs'=>100000]);

$ack = $js->publish('orders.new','payload',id : 'order-7');

$js->createConsumer('ORDERS','billing',['ack_wait'=>30_000_000_000]);

foreach($js->fetch('ORDERS','billing',batch : 10,timeout : 5) as $message){
    $message->ack();
}

$js->consume('ORDERS','billing',fn(Message $message) : null => $message->ack());
```

Streams ( create , update , info , list , purge , delete , read one message ) , publishing with acknowledgement , deduplication by message id and expected stream or sequence , durable pull consumers with `fetch()` and `consume()` , and `ack()` , `nack()` , `reject()` ( term ) and `progress()` ( in progress ) on the messages

`jetstream($domain)` talks to a JetStream domain. Not supported : NKey and JWT authentication , push consumers , the key value and object stores. A publish that was being written when the connection dropped can be lost , as in every core NATS client , use JetStream where that matters

* * *

## 📡 MQTT

```php
use Tak\Asyncio\Messaging\Mqtt;

$mqtt = (new Mqtt('mqtt://user:secret@127.0.0.1:1883',clientId : 'sensor-7',cleanSession : false,sessionExpiry : 3600,keepAlive : 30,will : ['topic'=>'status/sensor-7','body'=>'offline','qos'=>1,'retain'=>true]))->connect();

$mqtt->subscribe('commands/sensor-7/#',fn(Message $message) : null => run($message->body),qos : 1);

$mqtt->publish('readings/sensor-7','21.5',qos : 1,retain : true);

$mqtt->publish('events','payload',['unit'=>'celsius'],qos : 2,properties : ['messageExpiry'=>60]);
```

- `version : 5` is the default , `version : 4` speaks MQTT 3.1.1
- QoS 0 , 1 and 2 in both directions with the full acknowledgement flows , `publish()` with QoS 1 or 2 returns when the broker confirmed
- Retained messages , last will , persistent sessions , keep-alive pings , wildcards `+` and `#`
- MQTT 5 : user properties ( the `headers` ) , reason codes , session and message expiry , receive maximum , maximum packet size , subscription options ( `noLocal` , `retainAsPublished` , `retainHandling` ) , subscription identifiers , topic aliases from the server
- `maxInflight` bounds the unconfirmed publishes , more wait their turn , the receive maximum of the broker is honoured. It is `1024` by default and `20` on MQTT 3.1.1 , where the broker can not announce its limit and Mosquitto silently drops what goes over it
- After a reconnect the QoS 1 and 2 publishes that were not confirmed yet are sent again with the duplicate flag , and the subscriptions are sent again when the broker kept no session
- `manualAck : true` on a subscription delays the acknowledgement until `$message->ack()`
- Messages of a resumed session that arrive before the code subscribed again are kept , up to `maxOrphans` , and handed to the next matching `subscribe()` , the event `unhandled` reports them

Not supported : enhanced authentication ( `AUTH` packets ) , topic aliases on outgoing publishes , a request and reply helper , MQTT over WebSocket

* * *

## 🐇 RabbitMQ

```php
use Tak\Asyncio\Messaging\Amqp;

$amqp = (new Amqp('amqp://guest:guest@127.0.0.1:5672/%2f',confirms : true,prefetch : 20,heartbeat : 30))->connect();

$amqp->exchangeDeclare('events','topic',durable : true);

$amqp->queueDeclare('billing',durable : true,arguments : ['x-dead-letter-exchange'=>'dead']);

$amqp->queueBind('billing','events','orders.#');

$amqp->subscribe('billing',function(Message $message) : void {
    handle($message->json());
    $message->ack();
},declare : false);

$amqp->publish('orders.created',json_encode(['id'=>7]),['trace'=>'abc'],exchange : 'events',persistent : true,mandatory : true);

$channel = $amqp->channel();

$channel->txSelect();

$channel->publish('events','orders.paid','payload');

$channel->txCommit();
```

- `PLAIN` and `AMQPLAIN` authentication , virtual hosts , frame size and channel limit negotiation , heartbeats in both directions
- Exchanges , queues , bindings , exchange to exchange bindings , `basic.get` , consumers with tags , `ack` , `nack` , `reject` , `recover` , `qos`
- Publisher confirms : with `confirms : true` a publish returns when the broker confirmed and throws when it refused , a `mandatory` publish that can not be routed throws with code `312` , without confirms `onReturn()` of the channel receives it
- Transactions on a channel , `connection.blocked` as the events `blocked` and `unblocked` , during which publishes wait , and `channel.flow`
- `subscribe($queue)` declares the queue unless `declare : false` , messages must be settled unless `noAck : true`
- `publish($topic)` uses the default exchange , so the topic is the queue name , pass `exchange` to route through one
- Several channels with `channel()` , a channel error closes only that channel and is thrown to its callers

After a reconnect the client declares again what was declared through it , binds , restores `qos` , confirms and consumers , and emits `recover`. Deliveries that were not acknowledged are delivered again by the broker with `redelivered` , an `ack()` on a message of the old connection is ignored. A publish that was waiting for its confirm when the connection dropped fails with an error , because the client can not know whether the broker got it

Not supported : AMQP 1.0 , `EXTERNAL` authentication , the stream protocol

* * *

## 🪵 Kafka

```php
use Tak\Asyncio\Messaging\Kafka;

$kafka = (new Kafka('kafka://10.0.0.1:9092,10.0.0.2:9092',clientId : 'billing',acks : -1,linger : 0.01,compression : 'gzip'))->connect();

$position = $kafka->publish('orders',json_encode(['id'=>7]),['trace'=>'abc'],key : 'customer-3');

echo $position['partition'] , ' ' , $position['offset'] , PHP_EOL;

$kafka->subscribe('orders',function(Message $message) : void {
    handle($message->key,$message->body,$message->attribute('partition'),$message->attribute('offset'));
},group : 'billing',offset : 'earliest');

$subscription = $kafka->subscribe(['orders','payments'],group : 'audit',autoCommit : false);

foreach($subscription as $message){
    store($message);
    $message->ack();
    $kafka->commit($subscription);
}
```

- Producer : batches per partition with `linger` and `batchSize` , `acks` `0` , `1` or `-1` , keys with the same murmur2 partitioner as the Java client , a custom `partitioner` , headers , timestamps , tombstones , retries of retryable errors with a metadata refresh , `maxPending` bounds what waits , `flush()`
- Consumer : without a group it reads the given or all partitions from `earliest` , `latest` or an offset , with a group it joins , syncs , heartbeats , commits and rebalances with the `range` or `roundrobin` assignor
- With a handler a message is acknowledged when the handler returns. Without one , when iterating , call `$message->ack()` , only acknowledged offsets are committed
- `autoCommit` commits every `commitInterval` seconds and before a rebalance , `commit()` commits now
- `consumer($subscription)` gives `getAssignment()` , `getPositions()` , `getLag()` , `seek()` and `getStats()` , the event `rebalance` tells when partitions change
- `metadata()` , `partitions()` , `offsets()` , `createTopic()` and `deleteTopic()` for administration
- SASL `PLAIN` , `SCRAM-SHA-256` and `SCRAM-SHA-512` with `user` , `password` and `mechanism` , TLS with `kafkas://` or the `tls` option
- Delivery is at least once : after a rebalance or a crash the messages after the last commit are delivered again

Not supported : compression other than `gzip` ( `snappy` , `lz4` and `zstd` batches are reported as an error ) , the idempotent and the transactional producer , SASL `GSSAPI` and `OAUTHBEARER` , the cooperative rebalance protocol , static membership. Every request uses one fixed version of its API , the client checks `ApiVersions` at connect and fails with a clear message when a broker does not accept one of them

* * *

## 🛡️ Bounds

| Bound | Where |
|------------|------------|
| Messages waiting in a subscription | `capacity` of every `subscribe()` |
| Bytes waiting to be sent | `bufferSize` in NATS , `maxPending` in Kafka , `maxInflight` in MQTT , confirms in AMQP |
| Size of one frame or packet | `max_payload` of NATS , `maxPacketSize` of MQTT , `frameMax` of AMQP , `maxBytes` of a Kafka fetch |
| Reconnect attempts and delays | `maxReconnects` , `reconnectDelay` , `maxReconnectDelay` , `retries` and `retryDelay` in Kafka |
| Waiting for a reply | `requestTimeout` in NATS and Kafka , `ackTimeout` in MQTT , `timeout` in AMQP |

* * *

## 🧪 Tests

`tests/MessagingTest.php` runs every client against a mock broker written for the tests ( `tests/fixtures/brokers.php` ) that speaks the real protocol and can drop connections , refuse , stay silent and inject errors , so reconnects , redeliveries and rebalances are tested offline on both drivers

The four tests named `talks to a real` run against real brokers when they answer on `ASYNCIO_NATS` , `ASYNCIO_MQTT` , `ASYNCIO_AMQP` and `ASYNCIO_KAFKA` , see [testing.md](testing.md)