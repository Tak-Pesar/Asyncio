<?php

declare(strict_types = 1);

namespace Tak\Asyncio\ByteStream;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Resource;

use Tak\Asyncio\Cancellation;

use function Tak\Asyncio\async;

final class ResourceStream implements Resource {
	public const int CHUNK_SIZE = 8 * 1024;

	public function __construct(protected mixed $fp){
		@stream_set_blocking($fp,false);
	}
	private function shouldUseSingleRead(mixed $stream) : bool {
		$meta = stream_get_meta_data($stream);
		$streamType = strtolower(strval($meta['stream_type'] ?? null));
		return match(true){
			str_contains($streamType,'udp') => true,
			str_contains($streamType,'unix_dgram') => true,
			str_contains($streamType,'stdio') => true,
			default => false
		};
	}
	private function wait(bool $readable,? Cancellation $cancellation) : void {
		$cancellation?->throwIfCancelled();
		$suspension = Loop::getSuspension();
		$callback = static function(string $id) use($suspension) : void {
			Loop::cancel($id);
			$suspension->resume();
		};
		$watcher = $readable ? Loop::onReadable($this->fp,$callback) : Loop::onWritable($this->fp,$callback);
		$id = $cancellation?->subscribe(static function(? \Throwable $exception) use($suspension,$watcher) : void {
			Loop::cancel($watcher);
			$suspension->throw(is_null($exception) ? new \LogicException('Awaiting was cancelled') : $exception);
		});
		try {
			$suspension->suspend();
		} finally {
			$cancellation?->unsubscribe($id);
		}
	}
	public function read(? int $length = null,? Cancellation $cancellation = null) : ? string {
		$buffer = strval(null);
		$useSingleRead = boolval(is_null($length) and $this->shouldUseSingleRead($this->fp));
		do {
			$this->wait(true,$cancellation);
			$limit = is_null($length) ? self::CHUNK_SIZE : min(self::CHUNK_SIZE,$length - strlen($buffer));
			$chunk = ($limit > 0 ? fread($this->fp,$limit) : false);
			$buffer .= $chunk;
		} while($chunk !== false and $chunk !== strval(null) and $useSingleRead === false and (is_null($length) or strlen($buffer) < $length));
		return strlen($buffer) > 0 ? $buffer : null;
	}
	public function write(string $content,? Cancellation $cancellation = null) : ? int {
		$written = 0;
		$length = strlen($content);
		do {
			$this->wait(false,$cancellation);
			$result = fwrite($this->fp,substr($content,$written,self::CHUNK_SIZE));
			$written += intval($result);
		} while($result !== false and $written < $length);
		return empty($written) === false ? $written : null;
	}
	public function tell() : int | false {
		return async(fn() : int | false => ftell($this->fp))->await();
	}
	public function seek(int $offset,int $whence = SEEK_SET) : int {
		return async(fn() : int => fseek($this->fp,$offset,$whence))->await();
	}
	public function lock(int $operation = LOCK_SH | LOCK_EX) : bool {
		return async(fn() : bool => flock($this->fp,$operation))->await();
	}
	public function truncate(int $size) : bool {
		return async(fn() : bool => ftruncate($this->fp,$size))->await();
	}
	public function flush() : bool {
		return async(fn() : bool => fflush($this->fp))->await();
	}
	public function close() : bool {
		return async(fn() : bool => fclose($this->fp))->await();
	}
}

?>