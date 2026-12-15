<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Flow;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\ByteStream\ResourceStream;

final class Body implements \IteratorAggregate {
	public const int CHUNK = 65536;

	private ? string $content = null;
	private ? \Closure $reader = null;
	private ? \Closure $rewinder = null;
	private ? \Closure $closer = null;
	private ? \Closure $progress = null;
	private bool $ended = false;
	private bool $closed = false;
	private int $consumed = 0;
	private array $trailers = array();

	private function __construct(private ? int $length = null){
	}
	public static function from(mixed $source,? int $length = null) : self {
		if($source instanceof self){
			return $source;
		}
		$body = new self($length);
		if(is_null($source)){
			$body->content = strval(null);
			$body->length = 0;
		} else if(is_string($source) or is_int($source) or is_float($source) or $source instanceof \Stringable){
			$body->content = strval($source);
			$body->length = strlen($body->content);
		} else if(is_resource($source)){
			$start = @ftell($source);
			$stat = @fstat($source);
			if(is_null($length) and is_array($stat) and ($stat['mode'] & 0170000) === 0100000 and is_int($start)){
				$body->length = max(0,$stat['size'] - $start);
			}
			if(is_array($stat) and ($stat['mode'] & 0170000) === 0100000){
				$body->reader = static function() use($source) : ? string {
					if(is_resource($source) === false or feof($source)){
						return null;
					}
					$chunk = fread($source,self::CHUNK);
					return ($chunk === false or ($chunk === strval(null) and feof($source))) ? null : $chunk;
				};
			} else {
				$stream = new ResourceStream($source);
				$body->reader = static fn(? Cancellation $cancellation = null) : ? string => is_resource($source) ? $stream->read(null,$cancellation) : null;
			}
			if(is_int($start) and (stream_get_meta_data($source)['seekable'] ?? false)){
				$body->rewinder = static fn() : bool => is_resource($source) and fseek($source,$start) === 0;
			}
		} else if($source instanceof \Closure){
			$body->reader = $source;
		} else if(is_iterable($source)){
			$iterator = $source instanceof Flow ? $source->getIterator() : (is_array($source) ? new \ArrayIterator($source) : ($source instanceof \Iterator ? $source : new \IteratorIterator($source)));
			$started = false;
			$body->reader = static function() use($iterator,& $started) : ? string {
				$started ? $iterator->next() : $iterator->rewind();
				$started = true;
				return $iterator->valid() ? strval($iterator->current()) : null;
			};
			if(is_array($source)){
				$body->length ??= array_sum(array_map(static fn(mixed $part) : int => strlen(strval($part)),$source));
				$body->rewinder = static function() use(& $started) : bool {
					$started = false;
					return true;
				};
			}
		} else {
			throw new \InvalidArgumentException('Unsupported body of type '.get_debug_type($source));
		}
		return $body;
	}
	public static function file(string $path,int $offset = 0,? int $length = null) : self {
		$file = @fopen($path,'rb');
		if($file === false){
			throw new \RuntimeException('Could not open the file '.$path);
		}
		$size = intval(fstat($file)['size']);
		$offset = max(0,min($offset,$size));
		$left = $total = is_null($length) ? $size - $offset : max(0,min($length,$size - $offset));
		fseek($file,$offset);
		$body = new self($total);
		$body->reader = static function() use($file,& $left) : ? string {
			if($left <= 0 or is_resource($file) === false){
				return null;
			}
			$chunk = fread($file,min(self::CHUNK,$left));
			if($chunk === false or $chunk === strval(null)){
				throw new \RuntimeException('The file ended before all of its bytes were read');
			}
			$left -= strlen($chunk);
			return $chunk;
		};
		$body->rewinder = static function() use($file,$offset,$total,& $left) : bool {
			$left = $total;
			return is_resource($file) and fseek($file,$offset) === 0;
		};
		$body->closer = static fn() : bool => is_resource($file) and fclose($file);
		return $body;
	}
	public static function stream(\Closure $reader,? int $length = null,? \Closure $closer = null) : self {
		$body = new self($length);
		$body->reader = $reader;
		$body->closer = $closer;
		return $body;
	}
	public function replayable(\Closure $rewinder) : self {
		$this->rewinder = $rewinder;
		return $this;
	}
	public function read(? Cancellation $cancellation = null) : ? string {
		if($this->ended){
			return null;
		} else if($this->closed){
			throw new ClosedError('The body was closed before it was read completely');
		}
		if(is_null($this->reader)){
			$chunk = $this->content;
			$this->finish(true);
			if($chunk === strval(null) or is_null($chunk)){
				return null;
			}
		} else {
			try {
				do {
					$chunk = call_user_func($this->reader,$cancellation);
				} while($chunk === strval(null));
			} catch(\Throwable $error){
				$this->finish(false);
				throw $error;
			}
			if(is_null($chunk)){
				if(is_null($this->length) === false and $this->consumed !== $this->length){
					$this->finish(false);
					throw new HttpError('The body ended after '.$this->consumed.' of '.$this->length.' bytes');
				}
				$this->finish(true);
				return null;
			}
		}
		$this->consumed += strlen($chunk);
		is_null($this->progress) || call_user_func($this->progress,$this->consumed,$this->length);
		return $chunk;
	}
	public function buffer(int $limit = 0,? Cancellation $cancellation = null) : string {
		if(is_null($this->reader) and $this->ended === false and $this->closed === false){
			$content = strval($this->content);
			if($limit > 0 and strlen($content) > $limit){
				throw new HttpError('The body is larger than the limit of '.$limit.' bytes',413);
			}
			return $content;
		}
		$content = strval(null);
		while(is_null($chunk = $this->read($cancellation)) === false){
			$content .= $chunk;
			if($limit > 0 and strlen($content) > $limit){
				$this->close();
				throw new HttpError('The body is larger than the limit of '.$limit.' bytes',413);
			}
		}
		return $content;
	}
	public function json(bool $associative = true,int $limit = 0,? Cancellation $cancellation = null) : mixed {
		try {
			return json_decode($this->buffer($limit,$cancellation),$associative,512,JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING);
		} catch(\JsonException $error){
			throw new HttpError('The body is not valid JSON , '.$error->getMessage(),400,$error);
		}
	}
	public function save(string $path,? Cancellation $cancellation = null) : int {
		$file = @fopen($path,'wb');
		if($file === false){
			throw new \RuntimeException('Could not open the file '.$path);
		}
		try {
			$written = 0;
			while(is_null($chunk = $this->read($cancellation)) === false){
				if(fwrite($file,$chunk) !== strlen($chunk)){
					throw new \RuntimeException('Could not write to the file '.$path);
				}
				$written += strlen($chunk);
			}
			return $written;
		} finally {
			fclose($file);
			$this->close();
		}
	}
	public function discard(int $limit = 0,? Cancellation $cancellation = null) : bool {
		$seen = 0;
		try {
			while(is_null($chunk = $this->read($cancellation)) === false){
				$seen += strlen($chunk);
				if($limit > 0 and $seen > $limit){
					$this->close();
					return false;
				}
			}
			return true;
		} catch(\Throwable){
			$this->close();
			return false;
		}
	}
	public function flow() : Flow {
		return Flow::generate(function() : \Generator {
			try {
				while(is_null($chunk = $this->read()) === false){
					yield $chunk;
				}
			} finally {
				$this->close();
			}
		});
	}
	public function getIterator() : \Generator {
		try {
			while(is_null($chunk = $this->read()) === false){
				yield $chunk;
			}
		} finally {
			$this->close();
		}
	}
	public function rewind() : bool {
		if(is_null($this->reader)){
			$this->ended = $this->closed = false;
		} else if($this->consumed === 0 and $this->ended === false and $this->closed === false){
			return true;
		} else if(is_null($this->rewinder) or $this->closed or call_user_func($this->rewinder) !== true){
			return false;
		}
		$this->consumed = 0;
		$this->ended = false;
		return true;
	}
	public function isReplayable() : bool {
		return is_null($this->reader) or is_null($this->rewinder) === false or ($this->consumed === 0 and $this->ended === false and $this->closed === false and $this->length === 0);
	}
	public function isBuffered() : bool {
		return is_null($this->reader);
	}
	public function isEmpty() : bool {
		return $this->length === 0;
	}
	public function isEnded() : bool {
		return $this->ended;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function getLength() : ? int {
		return $this->length;
	}
	public function getConsumed() : int {
		return $this->consumed;
	}
	public function getTrailers() : array {
		return $this->trailers;
	}
	public function setTrailers(array $trailers) : self {
		$this->trailers = $trailers;
		return $this;
	}
	public function onProgress(? \Closure $progress) : self {
		$this->progress = $progress;
		return $this;
	}
	public function onClose(\Closure $closer) : self {
		$previous = $this->closer;
		$this->closer = is_null($previous) ? $closer : static function(bool $complete) use($previous,$closer) : void {
			try {
				$previous($complete);
			} finally {
				$closer($complete);
			}
		};
		return $this;
	}
	public function pipe(\Closure $transform,? int $length = null) : self {
		$body = new self($length);
		$source = $this;
		$finished = false;
		$body->reader = static function(? Cancellation $cancellation = null) use($source,$transform,& $finished) : ? string {
			while($finished === false){
				$chunk = $source->read($cancellation);
				$finished = is_null($chunk);
				$output = $transform($chunk);
				if($output !== strval(null) and is_null($output) === false){
					return $output;
				}
			}
			return null;
		};
		$body->closer = static fn() : null => $source->close();
		$body->trailers = & $this->trailers;
		return $body;
	}
	private function finish(bool $complete) : void {
		if($this->ended or $this->closed){
			return;
		} else if($complete){
			$this->ended = true;
			if(is_null($this->rewinder) or is_null($this->reader)){
				$this->release(true);
			}
		} else {
			$this->closed = true;
			$this->release(false);
		}
	}
	private function release(bool $complete) : void {
		$closer = $this->closer;
		$this->closer = null;
		is_null($closer) || $closer($complete);
	}
	public function close() : void {
		if($this->ended or is_null($this->reader)){
			$this->ended = true;
			$this->rewinder = null;
			$this->release(true);
		} else {
			$this->finish(false);
		}
	}
	public function __destruct(){
		try {
			$this->close();
		} catch(\Throwable){
		}
	}
}

?>