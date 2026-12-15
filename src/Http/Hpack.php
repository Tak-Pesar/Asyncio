<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Hpack {
	private const array FIXED = array(array(':authority',''),array(':method','GET'),array(':method','POST'),array(':path','/'),array(':path','/index.html'),array(':scheme','http'),array(':scheme','https'),array(':status','200'),array(':status','204'),array(':status','206'),array(':status','304'),array(':status','400'),array(':status','404'),array(':status','500'),array('accept-charset',''),array('accept-encoding','gzip, deflate'),array('accept-language',''),array('accept-ranges',''),array('accept',''),array('access-control-allow-origin',''),array('age',''),array('allow',''),array('authorization',''),array('cache-control',''),array('content-disposition',''),array('content-encoding',''),array('content-language',''),array('content-length',''),array('content-location',''),array('content-range',''),array('content-type',''),array('cookie',''),array('date',''),array('etag',''),array('expect',''),array('expires',''),array('from',''),array('host',''),array('if-match',''),array('if-modified-since',''),array('if-none-match',''),array('if-range',''),array('if-unmodified-since',''),array('last-modified',''),array('link',''),array('location',''),array('max-forwards',''),array('proxy-authenticate',''),array('proxy-authorization',''),array('range',''),array('referer',''),array('refresh',''),array('retry-after',''),array('server',''),array('set-cookie',''),array('strict-transport-security',''),array('transfer-encoding',''),array('user-agent',''),array('vary',''),array('via',''),array('www-authenticate',''));
	private const array CODES = array(0x1ff8,0x7fffd8,0xfffffe2,0xfffffe3,0xfffffe4,0xfffffe5,0xfffffe6,0xfffffe7,0xfffffe8,0xffffea,0x3ffffffc,0xfffffe9,0xfffffea,0x3ffffffd,0xfffffeb,0xfffffec,0xfffffed,0xfffffee,0xfffffef,0xffffff0,0xffffff1,0xffffff2,0x3ffffffe,0xffffff3,0xffffff4,0xffffff5,0xffffff6,0xffffff7,0xffffff8,0xffffff9,0xffffffa,0xffffffb,0x14,0x3f8,0x3f9,0xffa,0x1ff9,0x15,0xf8,0x7fa,0x3fa,0x3fb,0xf9,0x7fb,0xfa,0x16,0x17,0x18,0x0,0x1,0x2,0x19,0x1a,0x1b,0x1c,0x1d,0x1e,0x1f,0x5c,0xfb,0x7ffc,0x20,0xffb,0x3fc,0x1ffa,0x21,0x5d,0x5e,0x5f,0x60,0x61,0x62,0x63,0x64,0x65,0x66,0x67,0x68,0x69,0x6a,0x6b,0x6c,0x6d,0x6e,0x6f,0x70,0x71,0x72,0xfc,0x73,0xfd,0x1ffb,0x7fff0,0x1ffc,0x3ffc,0x22,0x7ffd,0x3,0x23,0x4,0x24,0x5,0x25,0x26,0x27,0x6,0x74,0x75,0x28,0x29,0x2a,0x7,0x2b,0x76,0x2c,0x8,0x9,0x2d,0x77,0x78,0x79,0x7a,0x7b,0x7ffe,0x7fc,0x3ffd,0x1ffd,0xffffffc,0xfffe6,0x3fffd2,0xfffe7,0xfffe8,0x3fffd3,0x3fffd4,0x3fffd5,0x7fffd9,0x3fffd6,0x7fffda,0x7fffdb,0x7fffdc,0x7fffdd,0x7fffde,0xffffeb,0x7fffdf,0xffffec,0xffffed,0x3fffd7,0x7fffe0,0xffffee,0x7fffe1,0x7fffe2,0x7fffe3,0x7fffe4,0x1fffdc,0x3fffd8,0x7fffe5,0x3fffd9,0x7fffe6,0x7fffe7,0xffffef,0x3fffda,0x1fffdd,0xfffe9,0x3fffdb,0x3fffdc,0x7fffe8,0x7fffe9,0x1fffde,0x7fffea,0x3fffdd,0x3fffde,0xfffff0,0x1fffdf,0x3fffdf,0x7fffeb,0x7fffec,0x1fffe0,0x1fffe1,0x3fffe0,0x1fffe2,0x7fffed,0x3fffe1,0x7fffee,0x7fffef,0xfffea,0x3fffe2,0x3fffe3,0x3fffe4,0x7ffff0,0x3fffe5,0x3fffe6,0x7ffff1,0x3ffffe0,0x3ffffe1,0xfffeb,0x7fff1,0x3fffe7,0x7ffff2,0x3fffe8,0x1ffffec,0x3ffffe2,0x3ffffe3,0x3ffffe4,0x7ffffde,0x7ffffdf,0x3ffffe5,0xfffff1,0x1ffffed,0x7fff2,0x1fffe3,0x3ffffe6,0x7ffffe0,0x7ffffe1,0x3ffffe7,0x7ffffe2,0xfffff2,0x1fffe4,0x1fffe5,0x3ffffe8,0x3ffffe9,0xffffffd,0x7ffffe3,0x7ffffe4,0x7ffffe5,0xfffec,0xfffff3,0xfffed,0x1fffe6,0x3fffe9,0x1fffe7,0x1fffe8,0x7ffff3,0x3fffea,0x3fffeb,0x1ffffee,0x1ffffef,0xfffff4,0xfffff5,0x3ffffea,0x7ffff4,0x3ffffeb,0x7ffffe6,0x3ffffec,0x3ffffed,0x7ffffe7,0x7ffffe8,0x7ffffe9,0x7ffffea,0x7ffffeb,0xffffffe,0x7ffffec,0x7ffffed,0x7ffffee,0x7ffffef,0x7fffff0,0x3ffffee);
	private const array LENGTHS = array(13,23,28,28,28,28,28,28,28,24,30,28,28,30,28,28,28,28,28,28,28,28,30,28,28,28,28,28,28,28,28,28,6,10,10,12,13,6,8,11,10,10,8,11,8,6,6,6,5,5,5,6,6,6,6,6,6,6,7,8,15,6,12,10,13,6,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,8,7,8,13,19,13,14,6,15,5,6,5,6,5,6,6,6,5,7,7,6,6,6,5,6,7,6,5,5,6,7,7,7,7,7,15,11,14,13,28,20,22,20,20,22,22,22,23,22,23,23,23,23,23,24,23,24,24,22,23,24,23,23,23,23,21,22,23,22,23,23,24,22,21,20,22,22,23,23,21,23,22,22,24,21,22,23,23,21,21,22,21,23,22,23,23,20,22,22,22,23,22,22,23,26,26,20,19,22,23,22,25,26,26,26,27,27,26,24,25,19,21,26,27,27,26,27,24,21,21,26,26,28,27,27,27,20,24,20,21,22,21,21,23,22,22,25,25,24,24,26,23,26,27,26,26,27,27,27,27,27,28,27,27,27,27,27,26);
	private const array SENSITIVE = array('authorization'=>true,'proxy-authorization'=>true,'set-cookie'=>true);

	private static ? array $tree = null;
	private static array $padding = array();
	private static array $steps = array();
	private static ? array $exact = null;
	private static array $named = array();
	private array $table = array();
	private int $size = 0;
	private int $limit;
	private ? int $update = null;

	public function __construct(private int $ceiling = 4096){
		$this->limit = $ceiling;
		if(is_null(self::$exact)){
			self::$exact = array();
			foreach(self::FIXED as $index => list($name,$value)){
				self::$exact[$name.chr(0).$value] ??= $index + 1;
				self::$named[$name] ??= $index + 1;
			}
		}
	}
	public function resize(int $limit) : void {
		$this->ceiling = $limit;
		$limit = min($limit,4096);
		if($limit !== $this->limit){
			$this->limit = $limit;
			$this->update = $limit;
			$this->evict(0);
		}
	}
	public function setCeiling(int $ceiling) : void {
		$this->ceiling = $ceiling;
	}
	public function encode(array $headers) : string {
		$block = strval(null);
		if(is_null($this->update) === false){
			$block .= self::integer($this->update,5,0x20);
			$this->update = null;
		}
		foreach($headers as list($name,$value)){
			$name = strtolower(strval($name));
			$value = strval($value);
			$index = self::$exact[$name.chr(0).$value] ?? null;
			$known = self::$named[$name] ?? null;
			if(is_null($index)){
				foreach($this->table as $position => list($other,$content)){
					if($other === $name){
						$known ??= $position + 62;
						if($content === $value){
							$index = $position + 62;
							break;
						}
					}
				}
			}
			if(is_null($index) === false){
				$block .= self::integer($index,7,0x80);
			} else if(isset(self::SENSITIVE[$name]) or ($name === 'cookie' and strlen($value) < 20)){
				$block .= self::integer($known ?? 0,4,0x10).(is_null($known) ? self::string($name) : strval(null)).self::string($value);
			} else if(strlen($name) + strlen($value) + 32 > $this->limit){
				$block .= self::integer($known ?? 0,4,0x00).(is_null($known) ? self::string($name) : strval(null)).self::string($value);
			} else {
				$block .= self::integer($known ?? 0,6,0x40).(is_null($known) ? self::string($name) : strval(null)).self::string($value);
				$this->insert($name,$value);
			}
		}
		return $block;
	}
	public function decode(string $block,int $maxSize = 65536) : array {
		$headers = array();
		$offset = 0;
		$length = strlen($block);
		$total = 0;
		$started = false;
		while($offset < $length){
			$byte = ord($block[$offset]);
			if($byte & 0x80){
				$index = self::number($block,$offset,7);
				list($name,$value) = $this->lookup($index);
			} else if(($byte & 0xe0) === 0x20){
				$limit = self::number($block,$offset,5);
				if($started or $limit > $this->ceiling){
					throw new HttpError('Invalid HPACK dynamic table size update');
				}
				$this->limit = $limit;
				$this->evict(0);
				continue;
			} else {
				$indexing = ($byte & 0xc0) === 0x40;
				$index = self::number($block,$offset,$indexing ? 6 : 4);
				$name = $index === 0 ? self::text($block,$offset) : $this->lookup($index)[0];
				$value = self::text($block,$offset);
				if($indexing){
					$this->insert($name,$value);
				}
			}
			$started = true;
			$total += strlen($name) + strlen($value) + 32;
			if($total <= $maxSize){
				$headers []= array($name,$value);
			}
		}
		if($total > $maxSize){
			throw new HttpError('The header list is larger than the limit of '.$maxSize.' bytes',431);
		}
		return $headers;
	}
	private function lookup(int $index) : array {
		if($index >= 1 and $index <= 61){
			return self::FIXED[$index - 1];
		} else if(isset($this->table[$index - 62])){
			return $this->table[$index - 62];
		} else {
			throw new HttpError('Invalid HPACK index '.$index);
		}
	}
	private function insert(string $name,string $value) : void {
		$size = strlen($name) + strlen($value) + 32;
		$this->evict($size);
		if($size <= $this->limit){
			array_unshift($this->table,array($name,$value));
			$this->size += $size;
		}
	}
	private function evict(int $needed) : void {
		while($this->table and $this->size + $needed > $this->limit){
			list($name,$value) = array_pop($this->table);
			$this->size -= strlen($name) + strlen($value) + 32;
		}
	}
	public function getSize() : int {
		return $this->size;
	}
	private static function integer(int $value,int $prefix,int $flags) : string {
		$max = (1 << $prefix) - 1;
		if($value < $max){
			return chr($flags | $value);
		}
		$data = chr($flags | $max);
		$value -= $max;
		while($value >= 128){
			$data .= chr(($value & 0x7f) | 0x80);
			$value >>= 7;
		}
		return $data.chr($value);
	}
	private static function number(string $block,int & $offset,int $prefix) : int {
		$max = (1 << $prefix) - 1;
		$value = ord($block[$offset++]) & $max;
		if($value < $max){
			return $value;
		}
		for($shift = 0;$shift <= 28;$shift += 7){
			if(isset($block[$offset]) === false){
				throw new HttpError('Truncated HPACK integer');
			}
			$byte = ord($block[$offset++]);
			$value += ($byte & 0x7f) << $shift;
			if(($byte & 0x80) === 0){
				return $value;
			}
		}
		throw new HttpError('HPACK integer overflow');
	}
	private static function string(string $value) : string {
		$length = 0;
		for($i = 0,$size = strlen($value);$i < $size;$i++){
			$length += self::LENGTHS[ord($value[$i])];
		}
		$length = ($length + 7) >> 3;
		if($length >= strlen($value)){
			return self::integer(strlen($value),7,0x00).$value;
		}
		$data = strval(null);
		$bits = $count = 0;
		for($i = 0,$size = strlen($value);$i < $size;$i++){
			$symbol = ord($value[$i]);
			$bits = ($bits << self::LENGTHS[$symbol]) | self::CODES[$symbol];
			$count += self::LENGTHS[$symbol];
			while($count >= 8){
				$count -= 8;
				$data .= chr(($bits >> $count) & 0xff);
			}
			$bits &= (1 << $count) - 1;
		}
		if($count > 0){
			$data .= chr((($bits << (8 - $count)) | (0xff >> $count)) & 0xff);
		}
		return self::integer($length,7,0x80).$data;
	}
	private static function text(string $block,int & $offset) : string {
		if(isset($block[$offset]) === false){
			throw new HttpError('Truncated HPACK string');
		}
		$huffman = boolval(ord($block[$offset]) & 0x80);
		$length = self::number($block,$offset,7);
		if($offset + $length > strlen($block)){
			throw new HttpError('Truncated HPACK string');
		}
		$data = substr($block,$offset,$length);
		$offset += $length;
		return $huffman ? self::inflate($data) : $data;
	}
	private static function inflate(string $data) : string {
		if(is_null(self::$tree)){
			$tree = array(array(null,null));
			foreach(self::CODES as $symbol => $code){
				$node = 0;
				for($bit = self::LENGTHS[$symbol] - 1;$bit >= 0;$bit--){
					$side = ($code >> $bit) & 1;
					if($bit === 0){
						$tree[$node][$side] = - $symbol - 1;
					} else {
						if(is_null($tree[$node][$side])){
							$tree []= array(null,null);
							$tree[$node][$side] = count($tree) - 1;
						}
						$node = $tree[$node][$side];
					}
				}
			}
			self::$tree = $tree;
			self::$padding = array(0=>true);
			for($node = 0,$depth = 1;$depth < 8;$depth++){
				$node = $tree[$node][1];
				self::$padding[$node] = true;
			}
		}
		$output = strval(null);
		$state = 0;
		for($i = 0,$size = strlen($data);$i < $size;$i++){
			$byte = ord($data[$i]);
			$step = self::$steps[$state][$byte] ?? null;
			if(is_null($step)){
				$node = $state;
				$emitted = strval(null);
				for($bit = 7;$bit >= 0;$bit--){
					$node = self::$tree[$node][($byte >> $bit) & 1];
					if(is_null($node)){
						break;
					} else if($node < 0){
						$emitted .= chr(- $node - 1);
						$node = 0;
					}
				}
				$step = self::$steps[$state][$byte] = array($node,$emitted);
			}
			if(is_null($step[0])){
				throw new HttpError('Invalid HPACK Huffman data');
			}
			$output .= $step[1];
			$state = $step[0];
		}
		if(isset(self::$padding[$state]) === false){
			throw new HttpError('Invalid HPACK Huffman padding');
		}
		return $output;
	}
}

?>