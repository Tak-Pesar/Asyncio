<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

final class Stream implements \IteratorAggregate {
	public const int CHUNK_SIZE = 1 << 16;

	private string $buffer;
	private bool $ended = false;
	private bool $closed = false;
	private int $received = 0;
	private int $sent = 0;
	private array $pending = array();
	private bool $referenced = true;

	public function __construct(private mixed $resource,public readonly bool $readable = true,public readonly bool $writable = false){
		$this->buffer = strval(null);
		@stream_set_blocking($resource,false);
		@stream_set_read_buffer($resource,0);
		@stream_set_write_buffer($resource,0);
	}
	public function read(? int $length = null,float $timeout = 0,? Cancellation $cancellation = null) : ? string {
		$limit = is_null($length) ? self::CHUNK_SIZE : max(1,$length);
		if($this->buffer !== strval(null)){
			$chunk = substr($this->buffer,0,$limit);
			$this->buffer = strval(substr($this->buffer,strlen($chunk)));
			return $chunk;
		}
		return $this->pull($limit,$timeout,$cancellation);
	}
	public function readExactly(int $length,float $timeout = 0,? Cancellation $cancellation = null) : string {
		$deadline = $timeout > 0 ? microtime(true) + $timeout : 0;
		while(strlen($this->buffer) < $length){
			$chunk = $this->pull(max(self::CHUNK_SIZE,$length - strlen($this->buffer)),$this->remaining($deadline),$cancellation);
			if(is_null($chunk)){
				throw new ClosedError('The stream ended after '.strlen($this->buffer).' of '.$length.' bytes');
			}
			$this->buffer .= $chunk;
		}
		$chunk = substr($this->buffer,0,$length);
		$this->buffer = strval(substr($this->buffer,$length));
		return $chunk;
	}
	public function readLine(int $limit = 1 << 20,float $timeout = 0,? Cancellation $cancellation = null) : ? string {
		$deadline = $timeout > 0 ? microtime(true) + $timeout : 0;
		$offset = 0;
		while(($position = strpos($this->buffer,chr(10),$offset)) === false){
			if(strlen($this->buffer) > $limit){
				throw new ProcessError('The line is longer than '.$limit.' bytes');
			}
			$offset = strlen($this->buffer);
			$chunk = $this->pull(self::CHUNK_SIZE,$this->remaining($deadline),$cancellation);
			if(is_null($chunk)){
				$line = $this->buffer;
				$this->buffer = strval(null);
				return $line === strval(null) ? null : $line;
			}
			$this->buffer .= $chunk;
		}
		$line = substr($this->buffer,0,$position);
		$this->buffer = strval(substr($this->buffer,$position + 1));
		return str_ends_with($line,chr(13)) ? substr($line,0,-1) : $line;
	}
	public function readAll(int $limit = 1 << 26,float $timeout = 0,? Cancellation $cancellation = null) : string {
		$deadline = $timeout > 0 ? microtime(true) + $timeout : 0;
		$data = $this->buffer;
		$this->buffer = strval(null);
		while(is_null($chunk = $this->pull(self::CHUNK_SIZE,$this->remaining($deadline),$cancellation)) === false){
			$data .= $chunk;
			if(strlen($data) > $limit){
				throw new ProcessError('The stream produced more than '.$limit.' bytes');
			}
		}
		return $data;
	}
	public function lines(int $limit = 1 << 20,? Cancellation $cancellation = null) : \Generator {
		while(is_null($line = $this->readLine($limit,0,$cancellation)) === false){
			yield $line;
		}
	}
	public function getIterator() : \Generator {
		while(is_null($chunk = $this->read()) === false){
			yield $chunk;
		}
	}
	public function write(string $data,float $timeout = 0,? Cancellation $cancellation = null) : int {
		if($this->writable === false){
			throw new \LogicException('The stream is not writable');
		}
		$deadline = $timeout > 0 ? microtime(true) + $timeout : 0;
		$length = strlen($data);
		$written = 0;
		while($written < $length){
			if($this->closed or is_resource($this->resource) === false){
				throw new ClosedError('The stream is closed');
			}
			$result = @fwrite($this->resource,$written === 0 ? $data : substr($data,$written,self::CHUNK_SIZE));
			if($result === false){
				$this->close();
				throw new ClosedError('The other side of the stream is closed');
			}
			$written += $result;
			$this->sent += $result;
			if($written < $length){
				$this->wait(false,$this->remaining($deadline),$cancellation);
			}
		}
		return $written;
	}
	public function end() : void {
		$this->close();
	}
	public function close() : void {
		if($this->closed === false){
			$this->closed = true;
			$this->ended = true;
			$pending = $this->pending;
			$this->pending = array();
			foreach(array_keys($pending) as $id){
				Loop::cancel($id);
			}
			if(is_resource($this->resource)){
				@fclose($this->resource);
			}
			foreach($pending as $callback){
				$callback(new ClosedError('The stream was closed'));
			}
		}
	}
	public function reference(bool $referenced = true) : static {
		$this->referenced = $referenced;
		foreach(array_keys($this->pending) as $id){
			$referenced ? Loop::reference($id) : Loop::unreference($id);
		}
		return $this;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function isEnded() : bool {
		return $this->ended and $this->buffer === strval(null);
	}
	public function getResource() : mixed {
		return $this->resource;
	}
	public function getStats() : array {
		return array('received'=>$this->received,'sent'=>$this->sent,'buffered'=>strlen($this->buffer),'closed'=>$this->closed);
	}
	private function pull(int $limit,float $timeout,? Cancellation $cancellation) : ? string {
		if($this->readable === false){
			throw new \LogicException('The stream is not readable');
		}
		while($this->ended === false and is_resource($this->resource)){
			$chunk = @fread($this->resource,$limit);
			if(is_string($chunk) and $chunk !== strval(null)){
				$this->received += strlen($chunk);
				return $chunk;
			}
			if($chunk === false or @feof($this->resource)){
				break;
			}
			$this->wait(true,$timeout,$cancellation);
		}
		$this->ended = true;
		return null;
	}
	private function remaining(float $deadline) : float {
		if($deadline <= 0){
			return 0;
		}
		$remaining = $deadline - microtime(true);
		if($remaining <= 0){
			throw new TimeoutError('Operation timed out');
		}
		return $remaining;
	}
	private function wait(bool $readable,float $timeout,? Cancellation $cancellation) : void {
		$cancellation = TaskState::cancellation($cancellation);
		$cancellation?->throwIfCancelled();
		$suspension = Loop::getSuspension();
		$callback = static function(string $id) use($suspension) : void {
			Loop::cancel($id);
			$suspension->resume();
		};
		$id = $readable ? Loop::onReadable($this->resource,$callback) : Loop::onWritable($this->resource,$callback);
		$this->referenced || Loop::unreference($id);
		$this->pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id) : void {
			Loop::cancel($id);
			$suspension->throw(is_null($exception) ? new CancelledError('The stream operation was cancelled') : $exception);
		};
		$timer = $timeout > 0 ? Loop::delay($timeout,static function() use($suspension,$id) : void {
			Loop::cancel($id);
			$suspension->throw(new TimeoutError('Operation timed out'));
		}) : null;
		$cancel = $cancellation?->subscribe($this->pending[$id]);
		try {
			$suspension->suspend();
		} finally {
			unset($this->pending[$id]);
			Loop::cancel($id);
			is_null($timer) || Loop::cancel($timer);
			$cancellation?->unsubscribe($cancel);
		}
	}
	public function __destruct(){
		$this->close();
	}
}

?>