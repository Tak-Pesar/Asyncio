<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\MessagingError;

final class Buffer {
	private int $offset = 0;

	public function __construct(private readonly string $data){
	}
	public static function int8(int $value) : string {
		return chr($value & 0xff);
	}
	public static function int16(int $value) : string {
		return pack('n',$value & 0xffff);
	}
	public static function int32(int $value) : string {
		return pack('N',$value & 0xffffffff);
	}
	public static function int64(int $value) : string {
		return pack('J',$value);
	}
	public static function string(? string $value) : string {
		return is_null($value) ? "\xff\xff" : pack('n',strlen($value)).$value;
	}
	public static function bytes(? string $value) : string {
		return is_null($value) ? "\xff\xff\xff\xff" : pack('N',strlen($value)).$value;
	}
	public static function list(? array $items,callable $encode) : string {
		return is_null($items) ? "\xff\xff\xff\xff" : pack('N',count($items)).implode(array_map($encode,array_values($items),array_keys($items)));
	}
	public static function varint(int $value) : string {
		$value = ($value << 1) ^ ($value >> 63);
		$encoded = strval(null);
		while(($value & ~0x7f) !== 0){
			$encoded .= chr($value & 0x7f | 0x80);
			$value = $value >> 7 & 0x01ffffffffffffff;
		}
		return $encoded.chr($value);
	}
	public function readInt8() : int {
		return unpack('c',$this->take(1))[1];
	}
	public function readInt16() : int {
		$value = unpack('n',$this->take(2))[1];
		return $value >= 0x8000 ? $value - 0x10000 : $value;
	}
	public function readInt32() : int {
		$value = unpack('N',$this->take(4))[1];
		return $value >= 0x80000000 ? $value - 0x100000000 : $value;
	}
	public function readInt64() : int {
		return unpack('J',$this->take(8))[1];
	}
	public function readString() : ? string {
		$length = $this->readInt16();
		return $length < 0 ? null : $this->take($length);
	}
	public function readBytes() : ? string {
		$length = $this->readInt32();
		return $length < 0 ? null : $this->take($length);
	}
	public function readList(callable $decode) : array {
		$count = $this->readInt32();
		$items = array();
		for($i = 0;$i < $count;$i++){
			$items []= $decode($this);
		}
		return $items;
	}
	public function readVarint() : int {
		$value = 0;
		for($shift = 0;$shift < 70;$shift += 7){
			$byte = ord($this->take(1));
			$value |= ($byte & 0x7f) << $shift;
			if(($byte & 0x80) === 0){
				return ($value >> 1 & 0x7fffffffffffffff) ^ -($value & 1);
			}
		}
		throw new MessagingError('The record has a number that can not be read',0,null,true);
	}
	public function take(int $length) : string {
		if($length < 0 or $this->offset + $length > strlen($this->data)){
			throw new MessagingError('The response is shorter than expected',0,null,true);
		}
		$data = substr($this->data,$this->offset,$length);
		$this->offset += $length;
		return $data;
	}
	public function remaining() : int {
		return strlen($this->data) - $this->offset;
	}
}

?>