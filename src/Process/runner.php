<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

$autoload = $argv[1] ?? strval(null);

if($autoload !== strval(null) and is_file($autoload)){
	require $autoload;
}

class_exists(Worker::class) || require __DIR__.DIRECTORY_SEPARATOR.'Worker.php';

Worker::main(array_slice($argv,2));

?>