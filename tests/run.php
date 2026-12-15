<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TimeoutCancellation;

use function Tak\Asyncio\async;

error_reporting(E_ALL);

ini_set('display_errors','1');

ini_set('memory_limit','-1');

set_error_handler(fn(int $level,string $message,string $file,int $line) : bool => (error_reporting() & $level) ? throw new \ErrorException($message,0,$level,$file,$line) : false);

$autoload = array_filter(array(getenv('ASYNCIO_AUTOLOAD') ?: null,dirname(__DIR__).'/vendor/autoload.php',dirname(__DIR__,3).'/autoload.php'),fn(? string $path) : bool => is_null($path) === false and is_file($path));

if(empty($autoload)){
	fwrite(STDERR,'The composer autoloader was not found , install the dependencies or set ASYNCIO_AUTOLOAD'.PHP_EOL);
	exit(2);
}

require current($autoload);

require __DIR__.DIRECTORY_SEPARATOR.'Support.php';

foreach(glob(__DIR__.DIRECTORY_SEPARATOR.'*Test.php') as $file){
	require $file;
}

$expected = getenv('ASYNCIO_TEST_DRIVER') ?: null;

if(is_null($expected) === false and strcasecmp($expected,Loop::name()) !== 0){
	fwrite(STDERR,'The tests were expected to run on the '.$expected.' driver but the loop picked '.Loop::name().PHP_EOL);
	exit(2);
}

$filter = $argv[1] ?? null;

$counts = array('passed'=>0,'failed'=>0,'skipped'=>0);

$started = hrtime(true);

$runner = async(static function() use($filter,&$counts) : void {
	foreach(Suite::$tests as $name => $callback){
		if(is_null($filter) === false and stripos($name,$filter) === false){
			continue;
		}
		$time = hrtime(true);
		try {
			async($callback)->await(new TimeoutCancellation(floatval(getenv('ASYNCIO_TEST_TIMEOUT') ?: 60)));
			$status = 'passed';
			$detail = null;
		} catch(Skipped $error){
			$status = 'skipped';
			$detail = $error->getMessage();
		} catch(\Throwable $error){
			$status = 'failed';
			$frames = array_values(array_filter($error->getTrace(),fn(array $frame) : bool => str_ends_with($frame['file'] ?? strval(null),'Test.php')));
			$frame = $frames[0] ?? array('file'=>$error->getFile(),'line'=>$error->getLine());
			$detail = ($error instanceof Failed ? strval(null) : get_class($error).' : ').$error->getMessage().chr(10).'    at '.basename($frame['file']).chr(58).$frame['line'];
		}
		Suite::cleanup();
		$counts[$status]++;
		printf('%-8s%s ( %.1f ms )'.PHP_EOL,$status,$name,(hrtime(true) - $time) / 1e6);
		if(is_null($detail) === false){
			echo str_repeat(chr(32),4),$detail,PHP_EOL;
		}
	}
});

Loop::run();

if($runner->isComplete() === false){
	$counts['failed']++;
	echo 'failed  The event loop stopped while a test was still waiting',PHP_EOL;
}

printf(PHP_EOL.'%s driver , PHP %s'.PHP_EOL.'%d passed , %d failed , %d skipped , %d assertions , %.2f s , %.1f MB'.PHP_EOL,Loop::name(),PHP_VERSION,$counts['passed'],$counts['failed'],$counts['skipped'],Suite::$assertions,(hrtime(true) - $started) / 1e9,memory_get_peak_usage() / 1048576);

exit($counts['failed'] > 0 ? 1 : 0);

?>