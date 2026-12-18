<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Upload {
	private bool $moved = false;

	public function __construct(public readonly string $name,public readonly string $filename,public readonly string $type,public readonly int $size,public readonly string $path,private readonly bool $temporary = true){
	}
	public static function from(string $path,? string $filename = null,? string $type = null) : self {
		if(is_file($path) === false or is_readable($path) === false){
			throw new \RuntimeException('The file '.$path.' is not readable');
		}
		return new self(strval(null),$filename ?? basename($path),$type ?? StaticFiles::type($filename ?? $path),intval(filesize($path)),$path,false);
	}
	public function getContents() : string {
		return Body::file($this->path)->buffer();
	}
	public function getBody() : Body {
		return Body::file($this->path);
	}
	public function getExtension() : string {
		return strtolower(pathinfo($this->filename,PATHINFO_EXTENSION));
	}
	public function getSafeName() : string {
		$name = preg_replace('/[^A-Za-z0-9._-]+/',chr(95),basename(str_replace(chr(92),'/',$this->filename)));
		return trim(strval($name),chr(46)) === strval(null) ? 'file' : ltrim(strval($name),chr(46));
	}
	public function moveTo(string $path) : void {
		if($this->moved){
			throw new \RuntimeException('The upload was already moved');
		}
		if(@rename($this->path,$path) === false and (@copy($this->path,$path) === false or @unlink($this->path) === false)){
			throw new \RuntimeException('Could not move the upload to '.$path);
		}
		$this->moved = true;
	}
	public function isMoved() : bool {
		return $this->moved;
	}
	public function __destruct(){
		if($this->temporary and $this->moved === false and is_file($this->path)){
			@unlink($this->path);
		}
	}
}

?>