<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Dns\DnsError;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\timeout;

use function Tak\Asyncio\Dns\resolver;

function listen(string $address,int $port,int $backlog = 128) : StreamSocket | false {
	$socket = socketConnector(str_contains($address,chr(58)) ? AF_INET6 : AF_INET);
	PHP_OS_FAMILY === 'Windows' or $socket->setOption(SO_REUSEADDR,1);
	return boolval($socket->bind($address,$port) and $socket->listen($backlog)) ? $socket : false;
}

function listenUnix(string $path,int $backlog = 128) : StreamSocket | false {
	if(file_exists($path) and @filetype($path) === 'socket'){
		@unlink($path);
	}
	$socket = socketConnector(AF_UNIX,SOCK_STREAM,0);
	return boolval($socket->bind($path,0) and $socket->listen($backlog)) ? $socket : false;
}

function bindUdp(string $address = '0.0.0.0',int $port = 0) : StreamSocket | false {
	$socket = socketConnector(str_contains($address,chr(58)) ? AF_INET6 : AF_INET,SOCK_DGRAM,SOL_UDP);
	return $socket->bind($address,$port) ? $socket : false;
}

function socketConnector(int $domain = AF_INET,int $type = SOCK_STREAM,int $protocol = SOL_TCP,bool $portable = false) : StreamSocket {
	return new StreamSocket($domain,$type,$protocol,$portable);
}

function connector(? Connector $connector = null) : Connector {
	static $default = null;
	if(is_null($connector) === false){
		$default = $connector;
	}
	return $default ??= new Connector;
}

function connect(string $host,int $port,float $timeout = -1) : StreamSocket | false {
	foreach(resolve($host,$timeout > 0 ? $timeout : 5) as $address){
		$socket = socketConnector(str_contains($address,chr(58)) ? AF_INET6 : AF_INET);
		if($socket->connect($address,$port,$timeout)){
			return $socket;
		}
		$socket->close();
	}
	return false;
}

function connectTls(string $host,int $port,TlsContext $context,float $timeout = -1) : StreamSocket | false {
	if(is_null($context->peerName) and filter_var($host,FILTER_VALIDATE_IP) === false){
		$context = clone $context;
		$context->peerName = $host;
	}
	foreach(resolve($host,$timeout > 0 ? $timeout : 5) as $address){
		$socket = socketConnector(str_contains($address,chr(58)) ? AF_INET6 : AF_INET,SOCK_STREAM,SOL_TCP,$context->requiresStream());
		if($socket->connect($address,$port,$timeout)){
			return $socket->setupTls($context,false,$timeout) ? $socket : false;
		}
		$socket->close();
	}
	return false;
}

function connectUnix(string $path,float $timeout = -1) : StreamSocket | false {
	$socket = socketConnector(AF_UNIX,SOCK_STREAM,0);
	return $socket->connect($path,0,$timeout) ? $socket : false;
}

function resolve(string $host,float $timeout = 5) : array {
	if(filter_var($host,FILTER_VALIDATE_IP)){
		return array($host);
	}
	try {
		return $timeout > 0 ? timeout(static fn() : array => resolver()->resolve($host),$timeout) : resolver()->resolve($host);
	} catch(TimeoutError $error){
		throw new DnsError('Could not resolve host : '.$host.' , the lookup timed out',0,$error);
	}
}

function createSocketPair(? array $context = null,int $chunkSize = PHP_INT_MAX) : array {
	$sockets = array();
	if(@socket_create_pair(PHP_OS_FAMILY === 'Windows' ? AF_INET : AF_UNIX,SOCK_STREAM,0,$sockets) === false){
		throw new \RuntimeException(sprintf('Failed to create socket pair , %s %d',socket_strerror(socket_last_error()),socket_last_error()));
	}
	foreach($sockets as $i => $socket){
		@socket_set_nonblock($socket);
		$sockets[$i] = StreamSocket::wrap($socket);
		if($context){
			@stream_context_set_options($sockets[$i]->getResource(),$context);
		}
	}
	return $sockets;
}

?>