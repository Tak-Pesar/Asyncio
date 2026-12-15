<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Stringable;

final class Binary implements Stringable {
	public const int GENERIC = 0;
	public const int FUNCTION = 1;
	public const int UUID = 4;
	public const int MD5 = 5;
	public const int USER = 128;

	public function __construct(public readonly string $data,public readonly int $subtype = self::GENERIC){
	}
	public function __toString() : string {
		return $this->data;
	}
}

?>