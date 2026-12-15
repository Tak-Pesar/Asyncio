<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Stringable;

final class Regex implements Stringable {
	public readonly string $flags;

	public function __construct(public readonly string $pattern,string $flags = ''){
		$flags = str_split($flags);
		sort($flags);
		$this->flags = implode($flags);
	}
	public function __toString() : string {
		return chr(47).$this->pattern.chr(47).$this->flags;
	}
}

?>