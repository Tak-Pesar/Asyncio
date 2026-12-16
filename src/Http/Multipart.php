<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Cancellation;

final class Multipart {
	private array $parts = array();
	public readonly string $boundary;

	public function __construct(iterable $fields = array(),? string $boundary = null){
		$this->boundary = $boundary ?? 'asyncio'.bin2hex(random_bytes(16));
		if(preg_match('/^[0-9A-Za-z\'()+_,\-.\/:=?]{1,70}$/',$this->boundary) !== 1){
			throw new \InvalidArgumentException('Invalid multipart boundary');
		}
		foreach($fields as $name => $value){
			foreach((is_array($value) and array_is_list($value)) ? $value : array($value) as $item){
				if($item instanceof Upload){
					$this->add(strval($name),$item->getBody(),$item->filename,$item->type);
				} else if(is_array($item)){
					$this->add(strval($name),$item['contents'] ?? strval(null),$item['filename'] ?? null,$item['type'] ?? null,$item['headers'] ?? array());
				} else {
					$this->add(strval($name),$item);
				}
			}
		}
	}
	public function add(string $name,mixed $contents,? string $filename = null,? string $type = null,iterable $headers = array()) : self {
		$escape = static fn(string $value) : string => str_replace(array(chr(34),chr(13),chr(10)),array('%22','%0D','%0A'),$value);
		$head = Headers::from($headers);
		$head->set('Content-Disposition','form-data; name="'.$escape($name).'"'.(is_null($filename) ? strval(null) : '; filename="'.$escape($filename).'"'));
		if(is_null($type) === false or is_null($filename) === false){
			$head->default('Content-Type',$type ?? StaticFiles::type(strval($filename)));
		}
		$this->parts []= array('--'.$this->boundary."\r\n".$head."\r\n",Body::from(is_bool($contents) ? strval(intval($contents)) : $contents));
		return $this;
	}
	public function addFile(string $name,string $path,? string $filename = null,? string $type = null) : self {
		return $this->add($name,Body::file($path),$filename ?? basename($path),$type);
	}
	public function getContentType() : string {
		return 'multipart/form-data; boundary='.$this->boundary;
	}
	public function getLength() : ? int {
		$length = strlen($this->boundary) + 6;
		foreach($this->parts as list($head,$body)){
			if(is_null($body->getLength())){
				return null;
			}
			$length += strlen($head) + $body->getLength() + 2;
		}
		return $length;
	}
	public function toBody() : Body {
		$parts = $this->parts;
		$boundary = $this->boundary;
		$index = 0;
		$stage = 0;
		$replayable = array_reduce($parts,static fn(bool $carry,array $part) : bool => $carry and $part[1]->isReplayable(),true);
		$reader = static function(? Cancellation $cancellation = null) use($parts,$boundary,& $index,& $stage) : ? string {
			while($index < count($parts)){
				list($head,$body) = $parts[$index];
				if($stage === 0){
					$stage = 1;
					return $head;
				}
				$chunk = $body->read($cancellation);
				if(is_null($chunk) === false){
					return $chunk;
				}
				$stage = 0;
				$index++;
				return "\r\n";
			}
			if($index === count($parts)){
				$index++;
				return '--'.$boundary."--\r\n";
			}
			return null;
		};
		$body = Body::stream($reader,$this->getLength());
		return $replayable ? $body->replayable(static function() use($parts,& $index,& $stage) : bool {
			$index = $stage = 0;
			return array_reduce($parts,static fn(bool $carry,array $part) : bool => $part[1]->rewind() and $carry,true);
		}) : $body;
	}
	public static function parse(Body $body,string $boundary,int $maxSize = 0,int $maxFileSize = 0,int $maxParts = 1000,int $maxFieldSize = 1 << 20,? string $directory = null,? Cancellation $cancellation = null) : array {
		$delimiter = "\r\n--".$boundary;
		$buffer = "\r\n";
		$total = 0;
		$more = static function() use($body,$maxSize,$cancellation,& $buffer,& $total) : bool {
			$chunk = $body->read($cancellation);
			if(is_null($chunk)){
				return false;
			}
			$total += strlen($chunk);
			if($maxSize > 0 and $total > $maxSize){
				$body->close();
				throw new HttpError('The multipart body is larger than the limit of '.$maxSize.' bytes',413);
			}
			$buffer .= $chunk;
			return true;
		};
		$malformed = static fn(string $reason) : HttpError => new HttpError('Malformed multipart body , '.$reason,400);
		while(($position = strpos($buffer,$delimiter)) === false){
			$buffer = substr($buffer,- strlen($delimiter));
			$more() || throw $malformed('the first boundary is missing');
		}
		$buffer = substr($buffer,$position + strlen($delimiter));
		$fields = $files = $pairs = array();
		$count = 0;
		while(true){
			while(strlen($buffer) < 2){
				$more() || throw $malformed('it ends after a boundary');
			}
			if(str_starts_with($buffer,'--')){
				break;
			}
			while(($end = strpos($buffer,"\r\n")) === false){
				(strlen($buffer) < 256 and $more()) || throw $malformed('the boundary line is invalid');
			}
			if(trim(substr($buffer,0,$end),"\t ") !== strval(null)){
				throw $malformed('the boundary line is invalid');
			}
			$buffer = substr($buffer,$end + 2);
			if(++$count > $maxParts){
				throw new HttpError('The multipart body has more than '.$maxParts.' parts',413);
			}
			while(($end = strpos($buffer,"\r\n\r\n")) === false and str_starts_with($buffer,"\r\n") === false){
				(strlen($buffer) < 16384 and $more()) || throw $malformed('the headers of a part are too large');
			}
			$headers = new Headers;
			if(str_starts_with($buffer,"\r\n")){
				$buffer = substr($buffer,2);
			} else {
				foreach(explode("\r\n",substr($buffer,0,$end)) as $line){
					$parts = explode(chr(58),$line,2);
					try {
						count($parts) === 2 ? $headers->add(trim($parts[0]),$parts[1]) : throw $malformed('a header line is invalid');
					} catch(\InvalidArgumentException){
						throw $malformed('a header line is invalid');
					}
				}
				$buffer = substr($buffer,$end + 4);
			}
			$disposition = Headers::parameters(strval($headers->first('content-disposition')));
			if(($disposition[0] ?? null) !== 'form-data' or isset($disposition['name']) === false){
				throw $malformed('a part has no name');
			}
			$name = $disposition['name'];
			$filename = $disposition['filename'] ?? null;
			$file = $path = null;
			if(is_null($filename) === false){
				$path = tempnam($directory ?? sys_get_temp_dir(),'asyncio');
				$file = $path === false ? false : fopen($path,'wb');
				if($file === false){
					throw new \RuntimeException('Could not create a temporary file for the upload');
				}
			}
			$content = strval(null);
			$size = 0;
			try {
				while(true){
					$position = strpos($buffer,$delimiter);
					$piece = $position === false ? substr($buffer,0,max(0,strlen($buffer) - strlen($delimiter))) : substr($buffer,0,$position);
					$buffer = $position === false ? substr($buffer,strlen($piece)) : substr($buffer,$position + strlen($delimiter));
					$size += strlen($piece);
					if(is_null($file)){
						if($size > $maxFieldSize){
							throw new HttpError('The field '.$name.' is larger than the limit of '.$maxFieldSize.' bytes',413);
						}
						$content .= $piece;
					} else {
						if($maxFileSize > 0 and $size > $maxFileSize){
							throw new HttpError('The file '.$name.' is larger than the limit of '.$maxFileSize.' bytes',413);
						}
						if($piece !== strval(null) and fwrite($file,$piece) !== strlen($piece)){
							throw new \RuntimeException('Could not write the upload to a temporary file');
						}
					}
					if($position !== false){
						break;
					}
					$more() || throw $malformed('the closing boundary is missing');
				}
			} catch(\Throwable $error){
				if(is_null($file) === false){
					fclose($file);
					@unlink($path);
				}
				$body->close();
				throw $error;
			}
			if(is_null($file)){
				$pairs []= rawurlencode($name).chr(61).rawurlencode($content);
			} else {
				fclose($file);
				$upload = new Upload($name,$filename,Headers::parameters(strval($headers->first('content-type','application/octet-stream')))[0] ?? 'application/octet-stream',$size,$path);
				if(str_ends_with($name,'[]')){
					$files[substr($name,0,-2)] []= $upload;
				} else {
					$files[$name] = $upload;
				}
			}
		}
		$body->discard(1 << 16,$cancellation);
		return array(Uri::parseQuery(implode(chr(38),$pairs)),$files);
	}
}

?>