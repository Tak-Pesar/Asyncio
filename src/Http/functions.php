<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

function client(? Client $client = null) : Client {
	static $default = null;
	if(is_null($client) === false){
		$default = $client;
	}
	return $default ??= new Client;
}

function request(string $method,Uri | string $uri,mixed ...$options) : Response {
	return client()->request($method,$uri,...$options);
}

function get(Uri | string $uri,mixed ...$options) : Response {
	return client()->request('GET',$uri,...$options);
}

function post(Uri | string $uri,mixed ...$options) : Response {
	return client()->request('POST',$uri,...$options);
}

function serve(callable $handler,string $address = '127.0.0.1',int $port = 8080,mixed ...$options) : Server {
	return (new Server($handler,...$options))->listen($address,$port);
}

?>