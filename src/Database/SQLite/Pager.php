<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

use function Tak\Asyncio\delay;

final class Pager {
	public const int NONE = 0;
	public const int SHARED = 1;
	public const int EXCLUSIVE = 2;

	public const string MAGIC = "SQLite format 3\0";
	public const string JOURNAL = 'd9d505f920a163d7';
	public const int PENDING = 0x40000000;
	public const int SECTOR = 512;
	public const int VERSION = 3045001;

	public int $pageSize = 4096;
	public int $usable = 4096;
	public int $count = 0;
	public int $reads = 0;
	private mixed $handle = null;
	private int $lock = self::NONE;
	private int $original = 0;
	private int $counter = -1;
	private int $limit;
	private array $cache = array();
	private array $dirty = array();
	private array $memory = array();
	private bool $writing = false;

	public function __construct(public readonly string $path,public readonly bool $readonly = false,public float $busy = 5,public bool $synchronous = true,int $pageSize = 4096,int $cacheSize = 2000){
		$this->limit = max(16,$cacheSize);
		if($pageSize >= 512 and $pageSize <= 65536 and ($pageSize & ($pageSize - 1)) === 0){
			$this->pageSize = $pageSize;
			$this->usable = $pageSize;
		} else {
			throw new \InvalidArgumentException('The page size must be a power of two between 512 and 65536 !');
		}
	}
	public function isMemory() : bool {
		return $this->path === strval(null) or $this->path === ':memory:';
	}
	public function isOpen() : bool {
		return $this->isMemory() or is_resource($this->handle);
	}
	public function isWriting() : bool {
		return $this->writing;
	}
	public function getLock() : int {
		return $this->lock;
	}
	public function open() : void {
		if($this->isMemory() or is_resource($this->handle)){
			return;
		}
		$handle = @fopen($this->path,$this->readonly ? 'rb' : 'cb+');
		if($handle === false and $this->readonly === false and is_file($this->path)){
			$handle = @fopen($this->path,'rb');
		}
		if($handle === false){
			throw new ConnectionError('Unable to open the database file '.$this->path);
		}
		$this->handle = $handle;
	}
	public function close() : void {
		if($this->writing){
			$this->rollback();
		}
		if(is_resource($this->handle)){
			@flock($this->handle,LOCK_UN);
			@fclose($this->handle);
		}
		$this->handle = null;
		$this->lock = self::NONE;
		$this->cache = array();
		$this->dirty = array();
		$this->memory = array();
		$this->counter = -1;
	}
	public function begin(bool $write) : bool {
		if($write and $this->readonly){
			throw new QueryError('attempt to write a readonly database',8);
		}
		$fresh = false;
		if($this->lock === self::NONE){
			$this->acquire($write ? self::EXCLUSIVE : self::SHARED);
			try {
				$fresh = $this->refresh();
			} catch(\Throwable $error){
				$this->release();
				throw $error;
			}
		} else if($write and $this->lock === self::SHARED){
			$counter = $this->counter;
			$this->acquire(self::EXCLUSIVE);
			$this->refresh();
			if($this->counter !== $counter){
				$this->release();
				throw new QueryError('database is locked',5);
			}
		}
		if($write and $this->writing === false){
			$this->prepare();
			$this->writing = true;
			$this->original = $this->count;
		}
		return $fresh;
	}
	private function acquire(int $mode) : void {
		$this->open();
		if($this->isMemory() === false){
			$deadline = microtime(true) + $this->busy;
			$pause = 0.001;
			while(flock($this->handle,($mode === self::EXCLUSIVE ? LOCK_EX : LOCK_SH) | LOCK_NB) === false){
				if(microtime(true) >= $deadline){
					if($this->lock !== self::NONE){
						@flock($this->handle,LOCK_UN);
						$this->lock = self::NONE;
						$this->counter = -1;
					}
					throw new QueryError('database is locked',5);
				}
				delay($pause);
				$pause = min($pause * 2,0.05);
				if(is_resource($this->handle) === false){
					throw new ConnectionError('The database was closed while waiting for a lock');
				}
			}
		}
		$this->lock = $mode;
	}
	private function release() : void {
		if(is_resource($this->handle)){
			flock($this->handle,LOCK_UN);
		}
		$this->lock = self::NONE;
	}
	private function refresh() : bool {
		if($this->isMemory()){
			$this->count = count($this->memory);
			$fresh = $this->counter === -1;
			$this->counter = 0;
			return $fresh;
		}
		$this->recover();
		clearstatcache(true,$this->path);
		$stat = fstat($this->handle);
		$size = intval($stat['size']);
		if($size === 0){
			$fresh = ($this->counter !== 0 or $this->count !== 0);
			$this->cache = array();
			$this->count = 0;
			$this->counter = 0;
			return $fresh;
		}
		$header = $this->fetch(0,100);
		if(strlen($header) < 100 or substr($header,0,16) !== self::MAGIC){
			throw new QueryError('file is not a database',26);
		}
		$pageSize = unpack('n',$header,16)[1];
		$pageSize = $pageSize === 1 ? 65536 : $pageSize;
		if($pageSize < 512 or ($pageSize & ($pageSize - 1)) !== 0){
			throw new QueryError('file is not a database',26);
		}
		if(ord($header[19]) > 2 or (ord($header[19]) === 2 and is_file($this->path.'-wal') and filesize($this->path.'-wal') > 0)){
			throw new UnsupportedError('The database uses write-ahead logging , which this driver does not implement');
		}
		$encoding = unpack('N',$header,56)[1];
		if($encoding > 1){
			throw new UnsupportedError('Only UTF-8 encoded databases are supported');
		}
		$counter = unpack('N',$header,24)[1];
		$count = unpack('N',$header,28)[1];
		if($count === 0 or unpack('N',$header,92)[1] !== $counter){
			$count = intdiv($size,$pageSize);
		}
		$fresh = ($counter !== $this->counter or $pageSize !== $this->pageSize or $count !== $this->count);
		if($fresh){
			$this->cache = array();
		}
		$this->pageSize = $pageSize;
		$this->usable = $pageSize - ord($header[20]);
		$this->count = $count;
		$this->counter = $counter;
		return $fresh;
	}
	private function prepare() : void {
		if($this->count === 0){
			return;
		}
		$header = $this->get(1);
		if(ord($header[18]) > 1 or ord($header[19]) > 1){
			throw new UnsupportedError('The database uses write-ahead logging , which this driver does not implement');
		} else if(unpack('N',$header,52)[1] !== 0){
			throw new UnsupportedError('Writing to auto-vacuum databases is not supported');
		} else if(unpack('N',$header,44)[1] > 4){
			throw new UnsupportedError('The schema format of the database is newer than this driver understands');
		}
	}
	private function recover() : void {
		$journal = $this->path.'-journal';
		clearstatcache(true,$journal);
		if(is_file($journal) === false or filesize($journal) < self::SECTOR){
			return;
		}
		$handle = @fopen($journal,'rb');
		if($handle === false){
			return;
		}
		try {
			$header = fread($handle,28);
			if(strlen($header) < 28 or bin2hex(substr($header,0,8)) !== self::JOURNAL){
				return;
			}
			if($this->readonly){
				throw new QueryError('attempt to write a readonly database',8);
			}
			if($this->lock !== self::EXCLUSIVE){
				$this->acquire(self::EXCLUSIVE);
				clearstatcache(true,$journal);
				if(is_file($journal) === false){
					return;
				}
			}
			$size = filesize($journal);
			$offset = 0;
			$pages = null;
			$pageSize = 0;
			while($offset + 28 <= $size){
				fseek($handle,$offset);
				$header = fread($handle,28);
				if(strlen($header) < 28 or bin2hex(substr($header,0,8)) !== self::JOURNAL){
					break;
				}
				list(,$records,$nonce,$original,$sector,$length) = unpack('N5',$header,8);
				$sector = ($sector < 32 or $sector > 65536) ? self::SECTOR : $sector;
				if($length < 512 or $length > 65536 or ($pageSize !== 0 and $length !== $pageSize)){
					break;
				}
				$pageSize = $length;
				$pages ??= $original;
				$offset += $sector;
				if($records === 0xffffffff){
					$records = intdiv($size - $offset,$pageSize + 8);
				}
				fseek($handle,$offset);
				for($i = 0;$i < $records;$i++){
					$entry = fread($handle,$pageSize + 8);
					if(strlen($entry) < $pageSize + 8){
						break 2;
					}
					$number = unpack('N',$entry)[1];
					$data = substr($entry,4,$pageSize);
					if(unpack('N',$entry,$pageSize + 4)[1] !== self::checksum($data,$nonce) or $number === 0){
						break 2;
					}
					fseek($this->handle,($number - 1) * $pageSize);
					self::put($this->handle,$data);
					$offset += $pageSize + 8;
				}
				$offset = intdiv($offset + $sector - 1,$sector) * $sector;
			}
			if(is_null($pages)){
				return;
			}
			fflush($this->handle);
			ftruncate($this->handle,$pages * $pageSize);
			$this->synchronous and fsync($this->handle);
		} finally {
			fclose($handle);
		}
		self::discard($journal);
		$this->cache = array();
		$this->counter = -1;
	}
	private static function retries() : int {
		return PHP_OS_FAMILY === 'Windows' ? 10 : 0;
	}
	private static function discard(string $journal) : void {
		for($attempt = 1;@unlink($journal) === false and $attempt <= self::retries();$attempt++){
			delay(0.005 * $attempt);
		}
		clearstatcache(true,$journal);
		if(is_file($journal)){
			$handle = @fopen($journal,'cb');
			if($handle === false or ftruncate($handle,0) === false){
				throw new QueryError('disk I/O error',10);
			}
			fclose($handle);
		}
	}
	private static function checksum(string $data,int $nonce) : int {
		$sum = $nonce;
		for($i = strlen($data) - 200;$i > 0;$i -= 200){
			$sum += ord($data[$i]);
		}
		return $sum & 0xffffffff;
	}
	private static function put(mixed $handle,string $data) : void {
		$length = strlen($data);
		$written = 0;
		while($written < $length){
			$result = fwrite($handle,$written === 0 ? $data : substr($data,$written));
			if($result === false or $result === 0){
				throw new QueryError('disk I/O error',10);
			}
			$written += $result;
		}
	}
	private function fetch(int $offset,int $length) : string {
		fseek($this->handle,$offset);
		$data = strval(null);
		while(strlen($data) < $length){
			$chunk = fread($this->handle,$length - strlen($data));
			if($chunk === false or $chunk === strval(null)){
				break;
			}
			$data .= $chunk;
		}
		$this->reads++;
		return $data;
	}
	public function get(int $number) : string {
		if(isset($this->dirty[$number])){
			return $this->dirty[$number];
		} else if(isset($this->cache[$number])){
			return $this->cache[$number];
		} else if($number < 1 or $number > $this->count){
			throw new QueryError('database disk image is malformed',11);
		}
		if($this->isMemory()){
			return $this->memory[$number] ?? str_repeat(chr(0),$this->pageSize);
		}
		$data = $this->fetch(($number - 1) * $this->pageSize,$this->pageSize);
		if(strlen($data) < $this->pageSize){
			$data = str_pad($data,$this->pageSize,chr(0));
		}
		if(count($this->cache) >= $this->limit){
			$this->cache = array_slice($this->cache,$this->limit >> 1,null,true);
		}
		return $this->cache[$number] = $data;
	}
	public function set(int $number,string $data) : void {
		if($this->writing === false){
			throw new QueryError('cannot write outside of a transaction',1);
		}
		$this->dirty[$number] = $data;
	}
	public function field(int $offset) : int {
		return $this->count === 0 ? 0 : unpack('N',$this->get(1),$offset)[1];
	}
	public function store(int $offset,int $value) : void {
		$this->set(1,substr_replace($this->get(1),pack('N',$value),$offset,4));
	}
	public function initialize() : void {
		$header = self::MAGIC.pack('nC6N12',$this->pageSize === 65536 ? 1 : $this->pageSize,1,1,0,64,32,32,0,1,0,0,0,4,0,0,1,0,0,0).str_repeat(chr(0),20).pack('N2',0,self::VERSION);
		$this->count = 1;
		$this->usable = $this->pageSize;
		$this->set(1,str_pad($header.chr(13).pack('nnnC',0,0,$this->usable === 65536 ? 0 : $this->usable,0),$this->pageSize,chr(0)));
	}
	public function allocate() : int {
		$trunk = $this->field(32);
		if($trunk !== 0){
			$data = $this->get($trunk);
			list(,$next,$leaves) = unpack('N2',$data);
			if($leaves > intdiv($this->usable,4) - 2){
				throw new QueryError('database disk image is malformed',11);
			}
			if($leaves > 0){
				$page = unpack('N',$data,4 + $leaves * 4)[1];
				$this->set($trunk,substr_replace($data,pack('N',$leaves - 1),4,4));
			} else {
				$page = $trunk;
				$this->store(32,$next);
			}
			if($page < 2 or $page > $this->count){
				throw new QueryError('database disk image is malformed',11);
			}
			$this->store(36,$this->field(36) - 1);
			return $page;
		}
		$this->count++;
		if($this->count === intdiv(self::PENDING,$this->pageSize) + 1){
			$this->count++;
		}
		return $this->count;
	}
	public function free(int $number) : void {
		if($number < 2 or $number > $this->count){
			throw new QueryError('database disk image is malformed',11);
		}
		$trunk = $this->field(32);
		if($trunk !== 0){
			$data = $this->get($trunk);
			$leaves = unpack('N',$data,4)[1];
			if($leaves < intdiv($this->usable,4) - 8){
				$data = substr_replace($data,pack('N',$leaves + 1),4,4);
				$this->set($trunk,substr_replace($data,pack('N',$number),8 + $leaves * 4,4));
				$this->store(36,$this->field(36) + 1);
				return;
			}
		}
		$this->set($number,str_pad(pack('N2',$trunk,0),$this->pageSize,chr(0)));
		$this->store(32,$number);
		$this->store(36,$this->field(36) + 1);
	}
	public function savepoint() : array {
		return array($this->dirty,$this->count,$this->writing,$this->original);
	}
	public function restore(array $savepoint) : void {
		list($this->dirty,$this->count,$writing,$original) = $savepoint;
		if($writing === false){
			$this->writing = false;
		}
	}
	public function commit(bool $unlock = true) : void {
		try {
			if($this->writing and empty($this->dirty) === false){
				$this->flush();
			}
		} catch(\Throwable $error){
			$this->dirty = array();
			$this->count = $this->original;
			$this->counter = -1;
			throw $error;
		} finally {
			$this->writing = false;
			if($unlock){
				$this->release();
			}
		}
	}
	private function flush() : void {
		$counter = ($this->field(24) + 1) & 0xffffffff;
		$header = $this->get(1);
		$header = substr_replace($header,pack('N2',$counter,$this->count),24,8);
		$header = substr_replace($header,pack('N2',$counter,self::VERSION),92,8);
		$this->dirty[1] = $header;
		ksort($this->dirty);
		if($this->isMemory()){
			$this->memory = array_replace($this->memory,$this->dirty);
			$this->memory = array_filter($this->memory,fn(int $number) : bool => $number <= $this->count,ARRAY_FILTER_USE_KEY);
			$this->dirty = array();
			$this->counter = 0;
			return;
		}
		$journal = $this->path.'-journal';
		$handle = @fopen($journal,'wb');
		for($attempt = 1;$handle === false and $attempt <= self::retries();$attempt++){
			delay(0.005 * $attempt);
			$handle = @fopen($journal,'wb');
		}
		if($handle === false){
			throw new QueryError('unable to open the rollback journal',14);
		}
		try {
			$nonce = random_int(0,0xffffffff);
			$records = strval(null);
			$total = 0;
			fseek($handle,self::SECTOR);
			foreach($this->dirty as $number => $data){
				if($number <= $this->original){
					$before = str_pad($this->fetch(($number - 1) * $this->pageSize,$this->pageSize),$this->pageSize,chr(0));
					$records .= pack('N',$number).$before.pack('N',self::checksum($before,$nonce));
					$total++;
					if(strlen($records) >= 1 << 20){
						self::put($handle,$records);
						$records = strval(null);
					}
				}
			}
			self::put($handle,$records);
			fseek($handle,0);
			self::put($handle,str_pad(hex2bin(self::JOURNAL).pack('N5',$total,$nonce,$this->original,self::SECTOR,$this->pageSize),self::SECTOR,chr(0)));
			fflush($handle);
			$this->synchronous and fsync($handle);
		} finally {
			fclose($handle);
		}
		foreach($this->dirty as $number => $data){
			fseek($this->handle,($number - 1) * $this->pageSize);
			self::put($this->handle,$data);
		}
		fflush($this->handle);
		$this->synchronous and fsync($this->handle);
		self::discard($journal);
		foreach($this->dirty as $number => $data){
			$this->cache[$number] = $data;
		}
		if(count($this->cache) > $this->limit){
			$this->cache = array_slice($this->cache,count($this->cache) - $this->limit,null,true);
		}
		$this->dirty = array();
		$this->counter = $counter;
	}
	public function rollback(bool $unlock = true) : void {
		$this->dirty = array();
		if($this->writing){
			$this->count = $this->original;
			$this->writing = false;
		}
		if($unlock){
			$this->release();
		}
	}
}

?>