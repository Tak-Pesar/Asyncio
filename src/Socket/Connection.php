<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Errors\ClosedError;

final class Connection {
	public const int COMPACT = 1 << 16;

	private string $incoming;
	private int $position = 0;
	private bool $writing = false;
	private bool $closed = false;
	private Waiters $writers;
	private ? \Throwable $failure = null;
	private float $opened;

	public function __construct(private readonly StreamSocket $socket,public float $timeout = -1,public int $limit = 1 << 24){
		$this->incoming = strval(null);
		$this->writers = new Waiters;
		$this->opened = microtime(true);
	}
	public function read(int $length,? float $timeout = null,? Cancellation $cancellation = null) : string {
		if($length > $this->limit){
			throw $this->fail(new \LengthException('The frame of '.$length.' bytes is larger than the limit of '.$this->limit.' bytes'));
		}
		while(strlen($this->incoming) - $this->position < $length){
			if($this->fill($timeout,$cancellation) === false){
				throw is_null($this->failure) ? $this->fail(new ClosedError('The connection was closed by the peer')) : $this->closed();
			}
		}
		$data = substr($this->incoming,$this->position,$length);
		$this->position += $length;
		$this->compact();
		return $data;
	}
	public function chunk(int $length = 1 << 16,? float $timeout = null,? Cancellation $cancellation = null) : ? string {
		if(strlen($this->incoming) === $this->position and $this->fill($timeout,$cancellation) === false){
			return null;
		}
		$data = substr($this->incoming,$this->position,$length);
		$this->position += strlen($data);
		$this->compact();
		return $data;
	}
	public function line(int $limit = 8192,? float $timeout = null,? Cancellation $cancellation = null,string $delimiter = "\r\n") : ? string {
		$scanned = 0;
		while(($end = strpos($this->incoming,$delimiter,$this->position + $scanned)) === false){
			$scanned = max(0,strlen($this->incoming) - $this->position - strlen($delimiter) + 1);
			if($scanned > $limit){
				throw $this->fail(new \LengthException('The line is longer than the limit of '.$limit.' bytes'));
			}
			if($this->fill($timeout,$cancellation) === false){
				if(strlen($this->incoming) === $this->position){
					return null;
				}
				throw is_null($this->failure) ? $this->fail(new ClosedError('The connection was closed in the middle of a line')) : $this->closed();
			}
		}
		if($end - $this->position > $limit){
			throw $this->fail(new \LengthException('The line is longer than the limit of '.$limit.' bytes'));
		}
		$data = substr($this->incoming,$this->position,$end - $this->position);
		$this->position = $end + strlen($delimiter);
		$this->compact();
		return $data;
	}
	public function peek(int $length,? float $timeout = null,? Cancellation $cancellation = null) : string {
		while(strlen($this->incoming) - $this->position < $length){
			if($this->fill($timeout,$cancellation) === false){
				break;
			}
		}
		return substr($this->incoming,$this->position,$length);
	}
	public function unread(string $data) : void {
		$this->incoming = $data.substr($this->incoming,$this->position);
		$this->position = 0;
	}
	public function buffered() : int {
		return strlen($this->incoming) - $this->position;
	}
	public function fill(? float $timeout = null,? Cancellation $cancellation = null) : bool {
		if($this->closed){
			throw $this->closed();
		}
		try {
			$chunk = $this->socket->read(null,$timeout ?? $this->timeout,0,$cancellation);
		} catch(\Throwable $error){
			if($this->closed){
				throw $this->closed();
			}
			throw $error;
		}
		if(is_string($chunk) === false or $chunk === strval(null)){
			if($this->closed){
				throw $this->closed();
			}
			return false;
		}
		if($this->position > self::COMPACT){
			$this->incoming = substr($this->incoming,$this->position);
			$this->position = 0;
		}
		$this->incoming .= $chunk;
		return true;
	}
	public function write(string $data,? float $timeout = null,? Cancellation $cancellation = null) : void {
		if($this->closed){
			throw $this->closed();
		}
		if($this->writing){
			$this->writers->wait(-1,$cancellation);
		} else {
			$this->writing = true;
		}
		try {
			if($this->closed){
				throw $this->closed();
			}
			$written = $this->socket->write($data,$timeout ?? $this->timeout,0,$cancellation);
			if($written !== strlen($data)){
				throw $this->fail(new ClosedError('The connection was closed while writing'));
			}
		} catch(\Throwable $error){
			if($error instanceof ClosedError === false and $this->closed === false){
				$this->fail($error);
			}
			throw $error;
		} finally {
			if($this->writers->wake() === false){
				$this->writing = false;
			}
		}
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
	public function getSocket() : StreamSocket {
		return $this->socket;
	}
	public function getStats() : array {
		return $this->socket->getStats() + array('opened'=>$this->opened,'buffered'=>$this->buffered(),'writers'=>count($this->writers));
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function isAlive() : bool {
		if($this->closed){
			return false;
		}
		try {
			return $this->buffered() > 0 or $this->socket->checkLiveness();
		} catch(\Throwable){
			return false;
		}
	}
	public function close() : void {
		if($this->closed === false){
			$this->closed = true;
			try {
				$this->socket->close();
			} catch(\Throwable){
			}
		}
	}
	public function linger(float $timeout = 2) : void {
		if($this->closed === false){
			$this->closed = true;
			try {
				$deadline = microtime(true) + $timeout;
				$this->socket->shutdown(1);
				while(($left = $deadline - microtime(true)) > 0 and is_string($this->socket->read(null,$left))){
				}
			} catch(\Throwable){
			}
			try {
				$this->socket->close();
			} catch(\Throwable){
			}
		}
	}
	private function closed() : ClosedError {
		if($this->failure instanceof ClosedError){
			return $this->failure;
		} else {
			return new ClosedError('The connection is closed'.(is_null($this->failure) ? strval(null) : ' , '.$this->failure->getMessage()),0,$this->failure);
		}
	}
	private function compact() : void {
		if($this->position === strlen($this->incoming)){
			$this->incoming = strval(null);
			$this->position = 0;
		}
	}
	public function __destruct(){
		$this->close();
	}
}

?>