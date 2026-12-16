<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

function client(string $dsn,mixed ...$options) : Client {
	$scheme = strtolower(strval(strstr($dsn,'://',true)));
	return match(true){
		in_array($scheme,array('nats','natss','nats+tls'),true) => new Nats($dsn,...$options),
		in_array($scheme,array('mqtt','mqtts'),true) => new Mqtt($dsn,...$options),
		in_array($scheme,array('amqp','amqps'),true) => new Amqp($dsn,...$options),
		in_array($scheme,array('kafka','kafkas','kafka+ssl'),true) => new Kafka($dsn,...$options),
		default => throw new MessagingError('The scheme '.json_encode($scheme).' does not name a messaging client , use nats , mqtt , amqp or kafka')
	};
}

function connect(string $dsn,mixed ...$options) : Client {
	return client($dsn,...$options)->connect();
}

?>