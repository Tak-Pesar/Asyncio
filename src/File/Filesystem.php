<?php

declare(strict_types = 1);

namespace Tak\Asyncio\File;

use Tak\Asyncio\Loop;

use Tak\Asyncio\FileDriver;

use function Tak\Asyncio\async;

use Swoole\Coroutine;

use Swoole\Coroutine\System;

final class Filesystem implements FileDriver {
	public function open(string $path,string $mode) : object {
		if($fp = @fopen($path,$mode)){
			return new class($fp){
				public function __construct(private mixed $fp){
					@stream_set_blocking($fp,false);
				}
				public function read(? int $length = null) : string {
					$content = is_null($length) ? stream_get_contents($this->fp) : fread($this->fp,$length);
					if($content === false){
						throw new \Exception('Could not read the file');
					}
					return $content;
				}
				public function write(string $content) : int {
					$length = strlen($content);
					$written = 0;
					while($written < $length){
						$result = fwrite($this->fp,substr($content,$written));
						if($result === false){
							throw new \Exception('Could not write to the file');
						}
						if($result === 0){
							throw new \Exception('Write operation stalled');
						}
						$written += $result;
					}
					return $written;
				}
				public function close() : void {
					if(is_resource($this->fp)){
						@fclose($this->fp);
					}
				}
				public function __destruct(){
					$this->close();
				}
			};
		} else {
			throw new \Exception('Could not open file : '.$path);
		}
	}
	public function read(string $path,? int $length = null) : string {
		if($this->native($path)){
			if(@file_exists($path) === false){
				throw new \Exception('Could not open file : '.$path);
			}
			$content = System::readFile($path);
			if($content === false){
				throw new \Exception('Could not read the file '.$path);
			}
			return is_null($length) ? $content : substr($content,0,$length);
		} else if($fp = @fopen($path,'rb')){
			@stream_set_blocking($fp,false);
			$content = @stream_get_contents($fp,$length);
			if($content === false){
				throw new \Exception('Could not read the file '.$path);
			}
			@fclose($fp);
			return $content;
		} else {
			throw new \Exception('Could not open file : '.$path);
		}
	}
	public function write(string $path,string $content) : int {
		if($this->native($path)){
			if(@is_dir(dirname($path)) === false or @is_dir($path)){
				throw new \Exception('Could not open file : '.$path);
			}
			$result = System::writeFile($path,$content);
			if($result === false){
				throw new \Exception('Could not write to the file '.$path);
			}
			return strlen($content);
		} else if($fp = @fopen($path,'wb')){
			@stream_set_blocking($fp,false);
			$length = strlen($content);
			$written = 0;
			while($written < $length){
				$result = @fwrite($fp,substr($content,$written));
				if($result === false){
					throw new \Exception('Could not write to the file '.$path);
				}
				if($result === 0){
					throw new \Exception('Write operation stalled');
				}
				$written += $result;
			}
			@fclose($fp);
			return $written;
		} else {
			throw new \Exception('Could not open file : '.$path);
		}
	}
	public function exists(string $path) : bool {
		return $this->run(static fn() : bool => @file_exists($path));
	}
	public function delete(string $path) : bool {
		return $this->run(static fn() : bool => @unlink($path));
	}
	public function mkdir(string $path,int $permissions = 0777,bool $recursive = true) : bool {
		return $this->run(static fn() : bool => @mkdir($path,$permissions,$recursive));
	}
	public function rmdir(string $path) : bool {
		if($this->isDirectory($path)){
			$items = $this->listFiles($path);
			foreach($items as $item){
				$fullPath = realpath($path).DIRECTORY_SEPARATOR.$item;
				if($this->isDirectory($fullPath)){
					$this->rmdir($fullPath);
				} else {
					$this->delete($fullPath);
				}
			}
		}
		return $this->run(static fn() : bool => @rmdir($path));
	}
	public function move(string $from,string $to) : bool {
		return $this->run(static fn() : bool => @rename($from,$to));
	}
	public function size(string $path) : int {
		$size = $this->run(static fn() : int | false => @filesize($path));
		if($size === false){
			throw new \Exception('Could not determine file size : '.$path);
		}
		return $size;
	}
	public function touch(string $path,? int $mtime = null,? int $atime = null) : bool {
		return $this->run(static fn() : bool => @\touch($path,$mtime,$atime));
	}
	public function isFile(string $path) : bool {
		return $this->run(static fn() : bool => @is_file($path));
	}
	public function isDirectory(string $path) : bool {
		return $this->run(static fn() : bool => @is_dir($path));
	}
	public function listFiles(string $path,int $sorting_order = SCANDIR_SORT_ASCENDING) : array {
		return $this->run(static function() use($path,$sorting_order) : array {
			if($files = @scandir($path,$sorting_order)){
				return array_values(array_diff($files,array('.','..')));
			} else {
				throw new \Exception('Failed to list directory : '.$path);
			}
		});
	}
	private function native(string $path) : bool {
		return Loop::name() === 'Swoole' and Coroutine::getCid() > 0 and str_contains($path,'://') === false;
	}
	private function run(\Closure $operation) : mixed {
		if(Loop::name() === 'Swoole' and Coroutine::getCid() < 0){
			return $operation();
		} else {
			return async($operation)->await();
		}
	}
}

?>