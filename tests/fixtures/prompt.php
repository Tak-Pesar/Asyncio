<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use function Tak\Asyncio\async;

use function Tak\Asyncio\ByteStream\getStdin;

use function Tak\Asyncio\ByteStream\getStdout;

require dirname(__DIR__).DIRECTORY_SEPARATOR.'bootstrap.php';

Loop::set($argv[1]);

async(static function() : void {
	$stdin = getStdin();
	$stdout = getStdout();
	foreach(array('first','second','third') as $prompt){
		$stdout->write($prompt.' : ');
	}
	$stdout->write(strrev(trim(strval($stdin->read()))).PHP_EOL);
});

Loop::run();

?>