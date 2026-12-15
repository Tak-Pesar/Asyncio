<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Tak\Asyncio\Database\Errors\ProtocolError;

abstract class Bson {
	public static function encode(array | object $document) : string {
		if($document instanceof \JsonSerializable){
			$document = $document->jsonSerialize();
		} else if(is_object($document)){
			$document = get_object_vars($document);
		}
		$body = strval(null);
		foreach($document as $key => $value){
			$key = strval($key);
			if(str_contains($key,chr(0))){
				throw new \InvalidArgumentException('BSON keys can not contain null bytes !');
			}
			$body .= self::element($key,$value);
		}
		return pack('V',strlen($body) + 5).$body.chr(0);
	}
	private static function element(string $key,mixed $value) : string {
		$name = $key.chr(0);
		switch(gettype($value)){
			case 'string':
				return chr(0x02).$name.pack('V',strlen($value) + 1).$value.chr(0);
			case 'integer':
				if($value >= -0x80000000 and $value <= 0x7fffffff){
					return chr(0x10).$name.pack('V',$value & 0xffffffff);
				} else {
					return chr(0x12).$name.pack('P',$value);
				}
			case 'double':
				return chr(0x01).$name.pack('e',$value);
			case 'boolean':
				return chr(0x08).$name.chr(intval($value));
			case 'NULL':
				return chr(0x0a).$name;
			case 'array':
				return chr(array_is_list($value) ? 0x04 : 0x03).$name.self::encode($value);
		}
		if($value instanceof ObjectId){
			return chr(0x07).$name.$value->bytes;
		} else if($value instanceof Binary){
			return chr(0x05).$name.pack('V',strlen($value->data)).chr($value->subtype).$value->data;
		} else if($value instanceof UTCDateTime){
			return chr(0x09).$name.pack('P',$value->milliseconds);
		} else if($value instanceof \DateTimeInterface){
			return chr(0x09).$name.pack('P',(new UTCDateTime($value))->milliseconds);
		} else if($value instanceof Int64){
			return chr(0x12).$name.pack('P',$value->value);
		} else if($value instanceof Timestamp){
			return chr(0x11).$name.pack('V2',$value->increment,$value->seconds);
		} else if($value instanceof Regex){
			return chr(0x0b).$name.$value->pattern.chr(0).$value->flags.chr(0);
		} else if($value instanceof Decimal128){
			return chr(0x13).$name.$value->bytes;
		} else if($value instanceof Code){
			if(is_null($value->scope)){
				return chr(0x0d).$name.pack('V',strlen($value->code) + 1).$value->code.chr(0);
			} else {
				$body = pack('V',strlen($value->code) + 1).$value->code.chr(0).self::encode($value->scope);
				return chr(0x0f).$name.pack('V',strlen($body) + 4).$body;
			}
		} else if($value instanceof MinKey){
			return chr(0xff).$name;
		} else if($value instanceof MaxKey){
			return chr(0x7f).$name;
		} else if($value instanceof \BackedEnum){
			return self::element($key,$value->value);
		} else if(is_object($value)){
			return chr(0x03).$name.self::encode($value);
		} else {
			throw new \InvalidArgumentException('The value of '.$key.' can not be encoded to BSON !');
		}
	}
	public static function decode(string $data,int &$offset = 0) : array {
		$size = strlen($data);
		if($offset + 5 > $size){
			throw new ProtocolError('Truncated BSON document');
		}
		$end = $offset + unpack('V',$data,$offset)[1] - 1;
		if($end >= $size or $end < $offset + 4 or $data[$end] !== chr(0)){
			throw new ProtocolError('Malformed BSON document');
		}
		$offset += 4;
		$document = array();
		while($offset < $end){
			$type = ord($data[$offset++]);
			$terminator = strpos($data,chr(0),$offset);
			if($terminator === false or $terminator >= $end){
				throw new ProtocolError('Malformed BSON key');
			}
			$key = substr($data,$offset,$terminator - $offset);
			$offset = $terminator + 1;
			$fixed = match($type){
				0x01 , 0x09 , 0x0f , 0x11 , 0x12 => 8,
				0x02 , 0x0c , 0x0d , 0x0e , 0x10 => 4,
				0x03 , 0x04 , 0x05 => 5,
				0x07 => 12,
				0x08 => 1,
				0x13 => 16,
				default => 0
			};
			if($offset + $fixed > $end){
				throw new ProtocolError('Truncated BSON value');
			}
			switch($type){
				case 0x01:
					$value = unpack('e',$data,$offset)[1];
					$offset += 8;
					break;
				case 0x02:
				case 0x0d:
				case 0x0e:
					$length = unpack('V',$data,$offset)[1];
					$value = substr($data,$offset + 4,$length - 1);
					$offset += 4 + $length;
					$value = $type === 0x0d ? new Code($value) : $value;
					break;
				case 0x03:
					$value = self::decode($data,$offset);
					break;
				case 0x04:
					$value = array_values(self::decode($data,$offset));
					break;
				case 0x05:
					$length = unpack('V',$data,$offset)[1];
					$value = new Binary(substr($data,$offset + 5,$length),ord($data[$offset + 4]));
					$offset += 5 + $length;
					break;
				case 0x06:
				case 0x0a:
					$value = null;
					break;
				case 0x07:
					$value = new ObjectId(substr($data,$offset,12));
					$offset += 12;
					break;
				case 0x08:
					$value = $data[$offset++] !== chr(0);
					break;
				case 0x09:
					$value = new UTCDateTime(unpack('P',$data,$offset)[1]);
					$offset += 8;
					break;
				case 0x0b:
					$middle = strpos($data,chr(0),$offset);
					$last = strpos($data,chr(0),intval($middle) + 1);
					if($middle === false or $last === false or $last >= $end){
						throw new ProtocolError('Malformed BSON regular expression');
					}
					$value = new Regex(substr($data,$offset,$middle - $offset),substr($data,$middle + 1,$last - $middle - 1));
					$offset = $last + 1;
					break;
				case 0x0c:
					$length = unpack('V',$data,$offset)[1];
					if($offset + 16 + $length > $end){
						throw new ProtocolError('Malformed BSON pointer');
					}
					$value = array('$ref'=>substr($data,$offset + 4,$length - 1),'$id'=>new ObjectId(substr($data,$offset + 4 + $length,12)));
					$offset += 16 + $length;
					break;
				case 0x0f:
					$length = unpack('V',$data,$offset + 4)[1];
					$code = substr($data,$offset + 8,$length - 1);
					$offset += 8 + $length;
					$value = new Code($code,self::decode($data,$offset));
					break;
				case 0x10:
					$value = unpack('V',$data,$offset)[1];
					$value = $value < 0x80000000 ? $value : $value - 0x100000000;
					$offset += 4;
					break;
				case 0x11:
					$parts = unpack('V2',$data,$offset);
					$value = new Timestamp($parts[1],$parts[2]);
					$offset += 8;
					break;
				case 0x12:
					$value = unpack('P',$data,$offset)[1];
					$offset += 8;
					break;
				case 0x13:
					$value = new Decimal128(substr($data,$offset,16));
					$offset += 16;
					break;
				case 0xff:
					$value = new MinKey;
					break;
				case 0x7f:
					$value = new MaxKey;
					break;
				default:
					throw new ProtocolError('Unknown BSON type '.$type);
			}
			if($offset > $end){
				throw new ProtocolError('Malformed BSON value');
			}
			$document[$key] = $value;
		}
		$offset = $end + 1;
		return $document;
	}
}

?>