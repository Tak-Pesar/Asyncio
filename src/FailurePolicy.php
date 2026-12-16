<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

enum FailurePolicy : string {
	case Cancel = 'cancel';

	case Collect = 'collect';

	case Ignore = 'ignore';
}

?>