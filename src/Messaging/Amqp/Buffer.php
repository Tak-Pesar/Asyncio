<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Messaging\MessagingError;

final class Buffer {
	public const int METHOD = 1;
	public const int HEADER = 2;
	public const int BODY = 3;
	public const int HEARTBEAT = 8;

	public const array PROPERTIES = array('contentType'=>'shortstr','contentEncoding'=>'shortstr','headers'=>'table','deliveryMode'=>'octet','priority'=>'octet','correlationId'=>'shortstr','replyTo'=>'shortstr','expiration'=>'shortstr','messageId'=>'shortstr','timestamp'=>'timestamp','type'=>'shortstr','userId'=>'shortstr','appId'=>'shortstr','clusterId'=>'shortstr');

	private int $offset = 0;
	private int $bits = 0;
	private int $bit = 8;

	public function __construct(private readonly string $data){
	}
	public static function frame(int $type,int $channel,string $payload) : string {
		return pack('CnN',$type,$channel,strlen($payload)).$payload.chr(0xce);
	}
	public static function method(int $channel,int $class,int $method,string $arguments = '') : string {
		return self::frame(self::METHOD,$channel,pack('nn',$class,$method).$arguments);
	}
	public static function content(int $channel,string $body,array $properties,int $frameMax) : string {
		$flags = 0;
		$encoded = strval(null);
		$bit = 15;
		foreach(self::PROPERTIES as $name => $kind){
			$value = $properties[$name] ?? null;
			if(is_null($value) === false){
				$flags |= 1 << $bit;
				$encoded .= match($kind){
					'shortstr' => self::shortstr(strval($value)),
					'octet' => chr(intval($value)),
					'timestamp' => pack('J',intval($value)),
					'table' => self::table((array) $value)
				};
			}
			$bit--;
		}
		$frames = self::frame(self::HEADER,$channel,pack('nnJn',60,0,strlen($body),$flags).$encoded);
		$limit = max(1,$frameMax - 8);
		for($offset = 0;$offset < strlen($body);$offset += $limit){
			$frames .= self::frame(self::BODY,$channel,substr($body,$offset,$limit));
		}
		return $frames;
	}
	public static function shortstr(string $value) : string {
		if(strlen($value) > 255){
			throw new MessagingError('The value '.substr($value,0,32).'... is longer than 255 bytes');
		}
		return chr(strlen($value)).$value;
	}
	public static function longstr(string $value) : string {
		return pack('N',strlen($value)).$value;
	}
	public static function bits(bool ...$bits) : string {
		$value = 0;
		foreach(array_values($bits) as $index => $bit){
			$value |= intval($bit) << $index;
		}
		return chr($value);
	}
	public static function table(array $table) : string {
		$encoded = strval(null);
		foreach($table as $name => $value){
			$encoded .= self::shortstr(strval($name)).self::field($value);
		}
		return self::longstr($encoded);
	}
	public static function field(mixed $value) : string {
		return match(true){
			is_null($value) => 'V',
			is_bool($value) => 't'.chr(intval($value)),
			is_int($value) => ($value >= -2147483648 and $value <= 2147483647) ? 'I'.pack('N',$value & 0xffffffff) : 'l'.pack('J',$value),
			is_float($value) => 'd'.pack('E',$value),
			is_string($value) => 'S'.self::longstr($value),
			$value instanceof \DateTimeInterface => 'T'.pack('J',$value->getTimestamp()),
			is_array($value) and array_is_list($value) => 'A'.self::longstr(implode(array_map(self::field(...),$value))),
			is_array($value) => 'F'.self::table($value),
			default => throw new MessagingError('A value of the type '.get_debug_type($value).' can not be sent in a table')
		};
	}
	public function octet() : int {
		$this->bit = 8;
		return ord($this->take(1));
	}
	public function short() : int {
		$this->bit = 8;
		return unpack('n',$this->take(2))[1];
	}
	public function long() : int {
		$this->bit = 8;
		return unpack('N',$this->take(4))[1];
	}
	public function longlong() : int {
		$this->bit = 8;
		return unpack('J',$this->take(8))[1];
	}
	public function text() : string {
		return $this->take($this->octet());
	}
	public function blob() : string {
		return $this->take($this->long());
	}
	public function flag() : bool {
		if($this->bit > 7){
			$this->bits = ord($this->take(1));
			$this->bit = 0;
		}
		return boolval($this->bits >> $this->bit++ & 1);
	}
	public function fields() : array {
		$table = new self($this->blob());
		$values = array();
		while($table->remaining() > 0){
			$name = $table->text();
			$values[$name] = $table->value();
		}
		return $values;
	}
	public function value() : mixed {
		$type = $this->take(1);
		switch($type){
			case 't':
				return $this->octet() !== 0;
			case 'b':
				return unpack('c',$this->take(1))[1];
			case 'B':
				return $this->octet();
			case 's':
			case 'U':
				$value = $this->short();
				return $value >= 0x8000 ? $value - 0x10000 : $value;
			case 'u':
				return $this->short();
			case 'I':
				$value = $this->long();
				return $value >= 0x80000000 ? $value - 0x100000000 : $value;
			case 'i':
				return $this->long();
			case 'l':
			case 'L':
				return $this->longlong();
			case 'f':
				return unpack('G',$this->take(4))[1];
			case 'd':
				return unpack('E',$this->take(8))[1];
			case 'D':
				$scale = $this->octet();
				$value = $this->long();
				return ($value >= 0x80000000 ? $value - 0x100000000 : $value) / (10 ** $scale);
			case 'S':
			case 'x':
				return $this->blob();
			case 'A':
				$items = new self($this->blob());
				$values = array();
				while($items->remaining() > 0){
					$values []= $items->value();
				}
				return $values;
			case 'T':
				return $this->longlong();
			case 'F':
				return $this->fields();
			case 'V':
				return null;
			default:
				throw new MessagingError('The table has a field of the type '.json_encode($type).' that is not known');
		}
	}
	public function properties() : array {
		$flags = $this->short();
		$properties = array();
		$bit = 15;
		foreach(self::PROPERTIES as $name => $kind){
			if($flags >> $bit & 1){
				$properties[$name] = match($kind){
					'shortstr' => $this->text(),
					'octet' => $this->octet(),
					'timestamp' => $this->longlong(),
					'table' => $this->fields()
				};
			}
			$bit--;
		}
		return $properties;
	}
	public function remaining() : int {
		return strlen($this->data) - $this->offset;
	}
	public function rest() : string {
		$data = strval(substr($this->data,$this->offset));
		$this->offset = strlen($this->data);
		return $data;
	}
	private function take(int $length) : string {
		if($length < 0 or $this->offset + $length > strlen($this->data)){
			throw new MessagingError('The frame is shorter than expected',0,null,true);
		}
		$data = substr($this->data,$this->offset,$length);
		$this->offset += $length;
		return $data;
	}
}

?>