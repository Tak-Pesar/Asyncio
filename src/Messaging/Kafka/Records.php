<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\MessagingError;

abstract class Records {
	public const array CODECS = array(0=>'none',1=>'gzip',2=>'snappy',3=>'lz4',4=>'zstd');

	public static function encode(array $records,string $compression = 'none') : string {
		$base = intval($records[0]['timestamp'] ?? microtime(true) * 1000);
		$maximum = $base;
		$payload = strval(null);
		foreach(array_values($records) as $index => $record){
			$timestamp = intval($record['timestamp'] ?? $base);
			$maximum = max($maximum,$timestamp);
			$body = chr(0).Buffer::varint($timestamp - $base).Buffer::varint($index);
			$body .= is_null($record['key'] ?? null) ? Buffer::varint(-1) : Buffer::varint(strlen($record['key'])).$record['key'];
			$body .= is_null($record['value'] ?? null) ? Buffer::varint(-1) : Buffer::varint(strlen($record['value'])).$record['value'];
			$headers = strval(null);
			$count = 0;
			foreach($record['headers'] ?? array() as $name => $values){
				foreach(is_array($values) ? $values : array($values) as $value){
					$headers .= Buffer::varint(strlen(strval($name))).$name.(is_null($value) ? Buffer::varint(-1) : Buffer::varint(strlen(strval($value))).$value);
					$count++;
				}
			}
			$body .= Buffer::varint($count).$headers;
			$payload .= Buffer::varint(strlen($body)).$body;
		}
		$codec = array_search($compression,self::CODECS,true);
		if($codec === 1){
			$payload = gzencode($payload);
		} else if($codec !== 0){
			throw new MessagingError('The compression '.$compression.' is not supported , use none or gzip');
		}
		$tail = Buffer::int16($codec).Buffer::int32(count($records) - 1).Buffer::int64($base).Buffer::int64($maximum).Buffer::int64(-1).Buffer::int16(-1).Buffer::int32(-1).Buffer::int32(count($records)).$payload;
		$head = Buffer::int32(-1).chr(2).hash('crc32c',$tail,true).$tail;
		return Buffer::int64(0).Buffer::int32(strlen($head)).$head;
	}
	public static function decode(string $data,int $from,? int & $next = null) : array {
		$records = array();
		$buffer = new Buffer($data);
		$next = $from;
		while($buffer->remaining() >= 12){
			$base = $buffer->readInt64();
			$length = $buffer->readInt32();
			if($length < 49 or $buffer->remaining() < $length){
				break;
			}
			$batch = new Buffer($buffer->take($length));
			$batch->readInt32();
			$magic = $batch->readInt8();
			if($magic !== 2){
				throw new MessagingError('The partition holds messages in the old format '.$magic.' , only record batches of the format 2 are supported');
			}
			$crc = $batch->take(4);
			$tail = $batch->take($batch->remaining());
			if(hash('crc32c',$tail,true) !== $crc){
				throw new MessagingError('A record batch is corrupt , its checksum does not match',2,null,true);
			}
			$batch = new Buffer($tail);
			$attributes = $batch->readInt16();
			$last = $batch->readInt32();
			$timestamp = $batch->readInt64();
			$batch->take(8 + 8 + 2 + 4);
			$count = $batch->readInt32();
			$next = max($next,$base + $last + 1);
			if($attributes & 0x20){
				continue;
			}
			$payload = $batch->take($batch->remaining());
			$codec = $attributes & 7;
			if($codec === 1){
				$payload = @gzdecode($payload);
				if($payload === false){
					throw new MessagingError('A compressed record batch can not be read',2,null,true);
				}
			} else if($codec !== 0){
				throw new MessagingError('The partition holds records compressed with '.(self::CODECS[$codec] ?? 'an unknown codec').' , only gzip is supported');
			}
			$reader = new Buffer($payload);
			for($i = 0;$i < $count;$i++){
				$record = new Buffer($reader->take($reader->readVarint()));
				$record->readInt8();
				$delta = $record->readVarint();
				$offset = $base + $record->readVarint();
				$length = $record->readVarint();
				$key = $length < 0 ? null : $record->take($length);
				$length = $record->readVarint();
				$value = $length < 0 ? null : $record->take($length);
				$headers = array();
				for($left = $record->readVarint();$left > 0;$left--){
					$name = $record->take($record->readVarint());
					$length = $record->readVarint();
					$header = $length < 0 ? null : $record->take($length);
					if(array_key_exists($name,$headers)){
						$headers[$name] = array_merge((array) $headers[$name],array($header));
					} else {
						$headers[$name] = $header;
					}
				}
				if($offset >= $from){
					$records []= array('offset'=>$offset,'timestamp'=>$timestamp + $delta,'key'=>$key,'value'=>$value,'headers'=>$headers);
				}
			}
		}
		return $records;
	}
	public static function murmur2(string $data) : int {
		$length = strlen($data);
		$hash = (0x9747b28c ^ $length) & 0xffffffff;
		$multiply = static function(int $a,int $b) : int {
			return (($a & 0xffff) * $b + ((($a >> 16) * $b & 0xffff) << 16)) & 0xffffffff;
		};
		for($i = 0;$i + 4 <= $length;$i += 4){
			$k = unpack('V',$data,$i)[1];
			$k = $multiply($k,0x5bd1e995);
			$k ^= $k >> 24;
			$k = $multiply($k,0x5bd1e995);
			$hash = $multiply($hash,0x5bd1e995) ^ $k;
		}
		$rest = $length & 3;
		if($rest === 3){
			$hash ^= ord($data[$i + 2]) << 16;
		}
		if($rest >= 2){
			$hash ^= ord($data[$i + 1]) << 8;
		}
		if($rest >= 1){
			$hash ^= ord($data[$i]);
			$hash = $multiply($hash,0x5bd1e995);
		}
		$hash ^= $hash >> 13;
		$hash = $multiply($hash,0x5bd1e995);
		$hash ^= $hash >> 15;
		return $hash & 0x7fffffff;
	}
}

?>