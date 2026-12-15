<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\ProtocolError;

use function Tak\Asyncio\Socket\resolve;

final class Stream {
	public const int HIGH_WATER = 1 << 20;
	public const int COMPACT = 1 << 16;

	private ? StreamSocket $socket = null;
	private string $incoming;
	private int $position = 0;
	private string $outgoing;
	private bool $flushing = false;
	private array $waiters = array();
	private ? \Throwable $failure = null;
	private bool $encrypted = false;

	public function __construct(public readonly Config $config){
		$this->incoming = strval(null);
		$this->outgoing = strval(null);
	}
	public function connect() : void {
		$this->close();
		$this->failure = null;
		$config = $this->config;
		$error = null;
		if(is_null($config->socket)){
			try {
				$addresses = resolve($config->host,$config->connectTimeout > 0 ? $config->connectTimeout : 5);
			} catch(\Throwable $error){
				throw new ConnectionError($error->getMessage(),0,$error);
			}
			foreach($addresses as $address){
				$socket = new StreamSocket(str_contains($address,chr(58)) ? AF_INET6 : AF_INET);
				try {
					if($socket->connect($address,intval($config->port),$config->connectTimeout)){
						$socket->setOption(TCP_NODELAY,1,SOL_TCP);
						$socket->setOption(SO_KEEPALIVE,1);
						$this->socket = $socket;
						break;
					}
				} catch(\Throwable $error){
				}
				$socket->close();
			}
		} else {
			$socket = new StreamSocket(AF_UNIX,SOCK_STREAM,0);
			try {
				if($socket->connect($config->socket,0,$config->connectTimeout)){
					$this->socket = $socket;
				} else {
					$socket->close();
				}
			} catch(\Throwable $error){
				$socket->close();
			}
		}
		if(is_null($this->socket)){
			$target = is_null($config->socket) ? $config->host.chr(58).$config->port : $config->socket;
			throw new ConnectionError('Could not connect to '.$target.(is_null($error) ? strval(null) : ' , '.$error->getMessage()),0,$error);
		}
	}
	public function encrypt(? TlsContext $context = null) : void {
		$context = clone ($context ?? $this->config->tls ?? new TlsContext);
		if(is_null($context->peerName) and is_null($this->config->socket) and filter_var($this->config->host,FILTER_VALIDATE_IP) === false){
			$context->peerName = $this->config->host;
		}
		if(strlen($this->incoming) > $this->position){
			throw new ProtocolError('Unexpected data before the TLS handshake');
		}
		try {
			$result = $this->socket()->setupTls($context);
		} catch(\Throwable $error){
			throw $this->fail(new ConnectionError('TLS handshake failed , '.$error->getMessage(),0,$error));
		}
		if($result === false){
			throw $this->fail(new ConnectionError('TLS handshake failed'));
		}
		$this->encrypted = true;
	}
	public function isEncrypted() : bool {
		return $this->encrypted;
	}
	public function isLocal() : bool {
		return is_null($this->config->socket) === false;
	}
	public function read(int $length,float $timeout = 0) : string {
		if($length > $this->config->maxPacketSize){
			throw $this->fail(new ProtocolError('The packet of '.$length.' bytes is larger than the limit of '.$this->config->maxPacketSize.' bytes'));
		}
		while(strlen($this->incoming) - $this->position < $length){
			$this->fill($timeout);
		}
		$data = substr($this->incoming,$this->position,$length);
		$this->position += $length;
		if($this->position === strlen($this->incoming)){
			$this->incoming = strval(null);
			$this->position = 0;
		}
		return $data;
	}
	public function line(float $timeout = 0) : string {
		$scanned = 0;
		while(($end = strpos($this->incoming,chr(13).chr(10),$this->position + $scanned)) === false){
			$scanned = max(0,strlen($this->incoming) - $this->position - 1);
			if($scanned > $this->config->maxPacketSize){
				throw $this->fail(new ProtocolError('The line is larger than the limit of '.$this->config->maxPacketSize.' bytes'));
			}
			$this->fill($timeout);
		}
		$data = substr($this->incoming,$this->position,$end - $this->position);
		$this->position = $end + 2;
		if($this->position === strlen($this->incoming)){
			$this->incoming = strval(null);
			$this->position = 0;
		}
		return $data;
	}
	public function buffered() : int {
		return strlen($this->incoming) - $this->position;
	}
	public function fill(float $timeout = 0) : void {
		$socket = $this->socket();
		$timeout = $timeout === 0.0 ? $this->config->timeout : $timeout;
		try {
			$chunk = $socket->read(null,$timeout > 0 ? $timeout : -1);
		} catch(\Throwable $error){
			throw $this->lost($socket,new ConnectionError('Reading from the server failed , '.$error->getMessage(),0,$error));
		}
		if(is_string($chunk) === false or $chunk === strval(null)){
			throw $this->lost($socket,new ConnectionError('The connection was closed by the server or timed out'));
		}
		if($this->position > self::COMPACT){
			$this->incoming = substr($this->incoming,$this->position);
			$this->position = 0;
		}
		$this->incoming .= $chunk;
	}
	public function write(string $data) : void {
		$socket = $this->socket();
		try {
			$written = $socket->write($data,$this->config->timeout > 0 ? $this->config->timeout : -1);
		} catch(\Throwable $error){
			throw $this->lost($socket,new ConnectionError('Writing to the server failed , '.$error->getMessage(),0,$error));
		}
		if($written !== strlen($data)){
			throw $this->lost($socket,new ConnectionError('Writing to the server failed'));
		}
	}
	public function send(string $data) : void {
		$this->socket();
		$this->outgoing .= $data;
		if($this->flushing === false){
			$this->flushing = true;
			Loop::defer(fn() : null => Loop::queue($this->flush(...)));
		}
		while(strlen($this->outgoing) > self::HIGH_WATER and is_null($this->failure)){
			$suspension = Loop::getSuspension();
			$this->waiters []= $suspension;
			$suspension->suspend();
		}
		if(is_null($this->failure) === false){
			throw $this->failure;
		}
	}
	private function flush() : void {
		try {
			while($this->outgoing !== strval(null) and is_null($this->socket) === false){
				$data = $this->outgoing;
				$this->outgoing = strval(null);
				$this->write($data);
				$this->release();
			}
		} catch(\Throwable){
		} finally {
			$this->flushing = false;
			$this->release();
		}
	}
	private function release() : void {
		$waiters = $this->waiters;
		$this->waiters = array();
		foreach($waiters as $suspension){
			$suspension->resume();
		}
	}
	private function socket() : StreamSocket {
		if(is_null($this->socket)){
			throw $this->failure ?? new ConnectionError('The connection is closed');
		}
		return $this->socket;
	}
	private function lost(StreamSocket $socket,\Throwable $error) : \Throwable {
		return $this->socket === $socket ? $this->fail($error) : $error;
	}
	public function fail(\Throwable $error) : \Throwable {
		if(is_null($this->failure)){
			$this->failure = $error;
			$this->close();
		}
		return $error;
	}
	public function getFailure() : ? \Throwable {
		return $this->failure;
	}
	public function isClosed() : bool {
		return is_null($this->socket);
	}
	public function isAlive() : bool {
		if(is_null($this->socket)){
			return false;
		}
		try {
			return $this->buffered() > 0 or $this->socket->checkLiveness();
		} catch(\Throwable){
			return false;
		}
	}
	public function close() : void {
		$socket = $this->socket;
		$this->socket = null;
		$this->incoming = strval(null);
		$this->outgoing = strval(null);
		$this->position = 0;
		$this->encrypted = false;
		if(is_null($socket) === false){
			try {
				$socket->close();
			} catch(\Throwable){
			}
		}
		$this->release();
	}
	public function __destruct(){
		$this->close();
	}
}

?>