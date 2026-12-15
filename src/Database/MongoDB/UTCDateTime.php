<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Stringable;

final class UTCDateTime implements Stringable {
	public readonly int $milliseconds;

	public function __construct(int | \DateTimeInterface | null $time = null){
		if(is_null($time)){
			$this->milliseconds = intval(floor(microtime(true) * 1000));
		} else if(is_int($time)){
			$this->milliseconds = $time;
		} else {
			$this->milliseconds = intval($time->format('U')) * 1000 + intdiv(intval($time->format('u')),1000);
		}
	}
	public function toDateTime() : \DateTimeImmutable {
		$seconds = intdiv($this->milliseconds - (($this->milliseconds % 1000 + 1000) % 1000),1000);
		$micro = (($this->milliseconds % 1000 + 1000) % 1000) * 1000;
		return \DateTimeImmutable::createFromFormat('U u',sprintf('%d %06d',$seconds,$micro),new \DateTimeZone('UTC'));
	}
	public function __toString() : string {
		return strval($this->milliseconds);
	}
}

?>