<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Stringable;

use JsonSerializable;

final class ObjectId implements Stringable , JsonSerializable {
	private static ? string $random = null;
	private static int $counter = 0;

	public readonly string $bytes;

	public function __construct(? string $id = null){
		if(is_null($id)){
			if(is_null(self::$random)){
				self::$random = random_bytes(5);
				self::$counter = random_int(0,0xffffff);
			}
			self::$counter = (self::$counter + 1) & 0xffffff;
			$this->bytes = pack('N',time()).self::$random.substr(pack('N',self::$counter),1);
		} else if(strlen($id) === 12){
			$this->bytes = $id;
		} else if(strlen($id) === 24 and ctype_xdigit($id)){
			$this->bytes = hex2bin($id);
		} else {
			throw new \InvalidArgumentException('Invalid ObjectId !');
		}
	}
	public function getTimestamp() : int {
		return unpack('N',$this->bytes)[1];
	}
	public function jsonSerialize() : array {
		return array('$oid'=>bin2hex($this->bytes));
	}
	public function __toString() : string {
		return bin2hex($this->bytes);
	}
}

?>