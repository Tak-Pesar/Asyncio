<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Socket\connector;

abstract class Session implements Client {
	protected ? Connection $connection = null;
	protected bool $connected = false;
	protected bool $closed = false;
	protected bool $started = false;
	protected array $servers = array();
	protected array $options = array();
	protected int $cursor = 0;
	protected array $listeners = array();
	protected array $counters = array('published'=>0,'received'=>0,'connects'=>0,'reconnects'=>0,'errors'=>0);
	protected ? \Throwable $failure = null;
	protected Waiters $waiting;

	public function __construct(string | array $servers,protected ? Connector $connector = null,protected ? TlsContext $tls = null,protected float $connectTimeout = 10,protected bool $reconnect = true,protected int $maxReconnects = -1,protected float $reconnectDelay = 0.25,protected float $maxReconnectDelay = 15){
		$this->waiting = new Waiters();
		foreach((array) $servers as $server){
			if(is_array($server)){
				$this->servers []= $server + array('scheme'=>static::SCHEMES[0],'host'=>'127.0.0.1','port'=>static::PORT,'secure'=>false,'user'=>null,'password'=>null,'path'=>strval(null));
			} else {
				list($endpoints,$options) = self::parse(strval($server),static::PORT,static::SCHEMES,static::SECURE);
				array_push($this->servers,...$endpoints);
				$this->options += $options;
			}
		}
		if(empty($this->servers)){
			throw new MessagingError('No server was given');
		}
	}
	public static function parse(string $dsn,int $port,array $schemes,array $secure) : array {
		$scheme = $schemes[0];
		if(preg_match('/^([a-z][a-z0-9+.-]*):\/\//i',$dsn,$match) === 1){
			$scheme = strtolower($match[1]);
			$dsn = substr($dsn,strlen($match[0]));
		}
		if(in_array($scheme,$schemes,true) === false and in_array($scheme,$secure,true) === false){
			throw new MessagingError('The scheme '.$scheme.' is not supported here');
		}
		$options = array();
		if(($position = strpos($dsn,chr(63))) !== false){
			parse_str(substr($dsn,$position + 1),$options);
			$dsn = substr($dsn,0,$position);
		}
		$path = strval(null);
		if(($position = strpos($dsn,chr(47))) !== false){
			$path = rawurldecode(substr($dsn,$position + 1));
			$dsn = substr($dsn,0,$position);
		}
		$user = $password = null;
		if(($position = strrpos($dsn,chr(64))) !== false){
			$credentials = explode(chr(58),substr($dsn,0,$position),2);
			$user = rawurldecode($credentials[0]);
			$password = array_key_exists(1,$credentials) ? rawurldecode($credentials[1]) : null;
			$dsn = substr($dsn,$position + 1);
		}
		$endpoints = array();
		foreach(array_filter(explode(chr(44),$dsn),static fn(string $part) : bool => $part !== strval(null)) ?: array('127.0.0.1') as $part){
			if(preg_match('/^\[([^\]]+)\](?::(\d+))?$/',$part,$match) === 1 or preg_match('/^([^:]+)(?::(\d+))?$/',$part,$match) === 1){
				$endpoints []= array('scheme'=>$scheme,'host'=>$match[1],'port'=>intval($match[2] ?? $port) ?: $port,'secure'=>in_array($scheme,$secure,true),'user'=>$user,'password'=>$password,'path'=>$path);
			} else {
				throw new MessagingError('The server address '.$part.' is not valid');
			}
		}
		return array($endpoints,$options);
	}
	public function connect() : static {
		if($this->closed){
			throw new ClosedError('The client is closed');
		}
		if($this->started === false){
			$this->started = true;
			try {
				$this->establish();
			} catch(\Throwable $error){
				$this->started = false;
				throw $error;
			}
			async($this->supervise(...))->ignore();
		}
		return $this;
	}
	public function on(string $event,\Closure $listener) : static {
		$this->listeners[$event] []= $listener;
		return $this;
	}
	public function isConnected() : bool {
		return $this->connected and $this->closed === false;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function getServers() : array {
		return array_map(static fn(array $server) : string => $server['host'].chr(58).$server['port'],$this->servers);
	}
	public function close() : void {
		if($this->closed === false){
			$this->closed = true;
			$this->connected = false;
			$connection = $this->connection;
			try {
				is_null($connection) || $this->goodbye($connection);
			} catch(\Throwable){
			}
			$this->connection = null;
			$connection?->close();
			$error = new ClosedError('The client was closed');
			$this->lost($error,true);
			$this->waiting->fail($error);
			$this->emit('close');
		}
	}
	abstract protected function handshake(Connection $connection,array $server) : void;
	abstract protected function loop(Connection $connection) : void;
	abstract protected function lost(\Throwable $error,bool $final) : void;
	protected function restore() : void {
	}
	protected function goodbye(Connection $connection) : void {
	}
	protected function emit(string $event,mixed ...$arguments) : void {
		foreach($this->listeners[$event] ?? array() as $listener){
			try {
				$listener(...$arguments);
			} catch(\Throwable){
			}
		}
	}
	protected function connection(float $timeout = 0) : Connection {
		$this->connect();
		while($this->connected === false or is_null($this->connection)){
			if($this->closed){
				throw new ClosedError('The client is closed'.(is_null($this->failure) ? strval(null) : ' : '.$this->failure->getMessage()),0,$this->failure);
			}
			$this->waiting->wait($timeout > 0 ? $timeout : $this->connectTimeout + $this->maxReconnectDelay);
		}
		return $this->connection;
	}
	protected function establish() : void {
		$failure = null;
		for($attempt = 0;$attempt < count($this->servers);$attempt++){
			$server = $this->servers[$this->cursor % count($this->servers)];
			$this->cursor++;
			$connection = null;
			try {
				$tls = $server['secure'] ? ($this->tls ?? new TlsContext()) : null;
				$socket = ($this->connector ?? connector())->connect($server['host'],$server['port'],$this->direct($server) ? $tls : null,null,$this->connectTimeout);
				$connection = new Connection($socket,-1,static::FRAME_LIMIT);
				$this->handshake($connection,$server);
				$this->connection = $connection;
				$this->connected = true;
				$this->failure = null;
				$this->counters['connects']++;
				return;
			} catch(\Throwable $error){
				$connection?->close();
				$failure = $error;
				$this->counters['errors']++;
				if($error instanceof MessagingError and $error->retryable === false){
					break;
				}
			}
		}
		throw $failure instanceof MessagingError ? $failure : new MessagingError('Could not connect to '.implode(' , ',$this->getServers()).' : '.$failure->getMessage(),0,$failure,true);
	}
	protected function direct(array $server) : bool {
		return true;
	}
	private function supervise() : void {
		while($this->closed === false){
			$connection = $this->connection;
			try {
				$this->loop($connection);
				$error = new ClosedError('The connection was closed by the server');
			} catch(\Throwable $failure){
				$error = $failure;
			}
			if($this->closed){
				break;
			}
			$this->connected = false;
			$this->connection = null;
			$this->failure = $error;
			$connection->close();
			$this->counters['errors']++;
			$fatal = ($error instanceof MessagingError and $error->retryable === false and $error->getCode() < 0);
			$this->lost($error,$this->reconnect === false or $fatal);
			$this->emit('disconnect',$error);
			if($this->reconnect === false or $fatal){
				$this->fail($error);
				break;
			}
			$delay = $this->reconnectDelay;
			for($attempt = 1;$this->closed === false;$attempt++){
				if($this->maxReconnects >= 0 and $attempt > $this->maxReconnects){
					$this->fail(new MessagingError('The connection was lost and could not be restored : '.$error->getMessage(),0,$error));
					return;
				}
				delay($delay * (0.5 + mt_rand(0,1000) / 2000));
				$delay = min($this->maxReconnectDelay,$delay * 2);
				if($this->closed){
					return;
				}
				try {
					$this->establish();
					$this->counters['reconnects']++;
					$this->restore();
					$this->waiting->wakeAll();
					$this->emit('reconnect');
					break;
				} catch(\Throwable $failure){
					$this->failure = $failure;
					$this->connected = false;
					$this->connection?->close();
					$this->connection = null;
					$this->emit('error',$failure);
					if($failure instanceof MessagingError and $failure->retryable === false){
						$this->fail($failure);
						return;
					}
				}
			}
		}
	}
	private function fail(\Throwable $error) : void {
		if($this->closed === false){
			$this->closed = true;
			$this->connected = false;
			$this->failure = $error;
			$this->lost($error,true);
			$this->waiting->fail($error instanceof ClosedError ? $error : new ClosedError('The client is closed : '.$error->getMessage(),0,$error));
			$this->emit('close',$error);
		}
	}
	public function __destruct(){
		$this->connection?->close();
	}
}

?>