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

$options = array('driver'=>getenv('ASYNCIO_TEST_DRIVER') ?: null,'swoole'=>getenv('ASYNCIO_SWOOLE') ?: 'swoole','file'=>null,'exclude'=>null,'timeout'=>getenv('ASYNCIO_TEST_TIMEOUT') ?: '60','repeat'=>'1','stress'=>getenv('ASYNCIO_STRESS') ?: '1','stop'=>false,'list'=>false,'services'=>false,'verbose'=>false,'help'=>false);

$filters = array();

foreach(array_slice($argv,1) as $argument){
	if(preg_match('/^--([a-z]+)(?:=(.*))?$/',$argument,$match) === 1 and array_key_exists($match[1],$options)){
		$options[$match[1]] = is_bool($options[$match[1]]) ? true : strval($match[2] ?? null);
	} else if(str_starts_with($argument,'--')){
		fwrite(STDERR,'The option '.$argument.' is not known , see --help'.PHP_EOL);
		exit(2);
	} else if($argument !== strval(null)){
		$filters []= $argument;
	}
}

if($options['help']){
	echo implode(PHP_EOL,array(
		'Usage : php tests/run.php [ options ] [ filter ... ]',
		strval(null),
		'  filter               only the tests whose name contains one of the filters',
		'  --driver=NAME        revolt , swoole or both , the default is the one the loop picks',
		'  --swoole=PATH        the swoole extension to load when php does not load it itself',
		'  --file=NAMES         only these test files , for example --file=Http,Messaging',
		'  --exclude=TEXTS      skip the tests whose name contains one of these , separated by commas',
		'  --timeout=SECONDS    the time limit of one test , 60 by default',
		'  --repeat=TIMES       run every selected test several times',
		'  --stress=FACTOR      multiply the size of the stress tests , 1 by default',
		'  --stop               stop after the first failure',
		'  --list               print the names of the selected tests',
		'  --services           print the real servers the tests look for and whether they answer',
		'  --verbose            print the trace of every failure',
		strval(null),
		'Environment : ASYNCIO_TEST_DRIVER , ASYNCIO_TEST_TIMEOUT , ASYNCIO_STRESS , ASYNCIO_SWOOLE , ASYNCIO_AUTOLOAD , ASYNCIO_REVOLT , ASYNCIO_NO_COMPOSER',
		'Servers     : '.implode(' , ',array_map(static fn(string $name) : string => 'ASYNCIO_'.strtoupper($name),array('mysql','mariadb','postgresql','mongodb','redis','redis_auth','redis_tls','nats','mqtt','amqp','kafka'))),
		strval(null),
		'Everything runs offline , the tests that need a real server are skipped when it does not answer'
	)),PHP_EOL;
	exit(0);
}

$driver = is_null($options['driver']) ? null : strtolower($options['driver']);

if(in_array($driver,array(null,'revolt','swoole','both'),true) === false){
	fwrite(STDERR,'The driver must be revolt , swoole or both'.PHP_EOL);
	exit(2);
}

if($driver === 'both' or ($driver === 'swoole' and extension_loaded('swoole') === false)){
	$code = 0;
	$rest = array_values(array_filter(array_slice($argv,1),static fn(string $argument) : bool => str_starts_with($argument,'--driver=') === false and str_starts_with($argument,'--swoole=') === false));
	foreach($driver === 'both' ? array('revolt','swoole') : array('swoole') as $name){
		$command = array(PHP_BINARY);
		if($name === 'swoole' and extension_loaded('swoole') === false){
			exec(escapeshellarg(PHP_BINARY).' -d extension='.escapeshellarg($options['swoole']).' -r '.escapeshellarg('exit(extension_loaded("swoole") ? 0 : 1);').' 2>&1',$output,$status);
			if($status !== 0){
				fwrite(STDERR,'The swoole extension could not be loaded from '.$options['swoole'].' , install it or pass --swoole=/path/to/swoole.so'.PHP_EOL);
				$code = max($code,2);
				continue;
			}
			array_push($command,'-d','extension='.$options['swoole']);
		}
		array_push($command,__FILE__,'--driver='.$name,...$rest);
		$process = proc_open($command,array(STDIN,STDOUT,STDERR),$pipes,null,array('ASYNCIO_SWOOLE'=>$options['swoole']) + getenv());
		$code = max($code,is_resource($process) ? proc_close($process) : 2);
		$driver === 'both' and print(PHP_EOL);
	}
	exit($code);
}

$autoload = getenv('ASYNCIO_AUTOLOAD') ?: __DIR__.DIRECTORY_SEPARATOR.'autoload.php';

if(is_file($autoload) === false){
	fwrite(STDERR,'The autoloader '.$autoload.' was not found'.PHP_EOL);
	exit(2);
}

require $autoload;

if(class_exists(\Revolt\EventLoop::class) === false and extension_loaded('swoole') === false){
	fwrite(STDERR,'The revolt/event-loop sources were not found and the swoole extension is not loaded , run composer install once , point ASYNCIO_REVOLT at a copy of revolt/event-loop or load the swoole extension'.PHP_EOL);
	exit(2);
}

if(is_null($driver) === false){
	Loop::set($driver);
}

require __DIR__.DIRECTORY_SEPARATOR.'Support.php';

Suite::$stress = max(0.01,floatval($options['stress']));

foreach(glob(__DIR__.DIRECTORY_SEPARATOR.'*Test.php') as $file){
	require $file;
}

$split = static fn(? string $list) : array => array_values(array_filter(array_map(trim(...),explode(chr(44),strval($list))),static fn(string $item) : bool => $item !== strval(null)));

$files = array_map(static fn(string $name) : string => strtolower(basename($name,'Test.php')),$split($options['file']));

$excluded = $split($options['exclude']);

$selected = array();

foreach(Suite::$tests as $name => $callback){
	$wanted = (empty($filters) or empty(array_filter($filters,static fn(string $filter) : bool => stripos($name,$filter) !== false)) === false);
	$wanted = ($wanted and (empty($files) or in_array(strtolower(Suite::$origins[$name]),$files,true)));
	$wanted = ($wanted and empty(array_filter($excluded,static fn(string $text) : bool => stripos($name,$text) !== false)));
	if($wanted){
		$selected[$name] = $callback;
	}
}

if($options['list']){
	$origin = null;
	foreach($selected as $name => $callback){
		if($origin !== Suite::$origins[$name]){
			$origin = Suite::$origins[$name];
			echo $origin,PHP_EOL;
		}
		echo str_repeat(chr(32),4),$name,PHP_EOL;
	}
	echo PHP_EOL,count($selected),' tests',PHP_EOL;
	exit(0);
}

$counts = array('passed'=>0,'failed'=>0,'skipped'=>0);

$failures = array();

$started = hrtime(true);

$timeout = max(1,floatval($options['timeout']));

$runner = async(static function() use($selected,$options,$timeout,& $counts,& $failures) : void {
	if($options['services']){
		foreach(array_keys(Suite::SERVICES) as $name){
			printf('%-12s%-13s%-22s%s'.PHP_EOL,$name,Suite::reachable(Suite::service($name)) ? 'answers' : 'unreachable','ASYNCIO_'.strtoupper($name),preg_replace('~://[^@/]*@~','://***@',Suite::service($name)));
		}
		return;
	}
	for($round = 1;$round <= max(1,intval($options['repeat']));$round++){
		foreach($selected as $name => $callback){
			$time = hrtime(true);
			try {
				async($callback)->await(new TimeoutCancellation($timeout));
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
				if($options['verbose']){
					$detail .= chr(10).'    '.str_replace(chr(10),chr(10).'    ',$error->getTraceAsString());
				}
				$failures []= $name;
			}
			Suite::cleanup();
			$counts[$status]++;
			printf('%-8s%s ( %.1f ms )'.PHP_EOL,$status,$name,(hrtime(true) - $time) / 1e6);
			if(is_null($detail) === false){
				echo str_repeat(chr(32),4),$detail,PHP_EOL;
			}
			if($status === 'failed' and $options['stop']){
				return;
			}
		}
	}
});

Loop::run();

if($options['services']){
	exit(0);
}

if($runner->isComplete() === false){
	$counts['failed']++;
	echo 'failed  The event loop stopped while a test was still waiting',PHP_EOL;
}

if(empty($failures) === false){
	echo PHP_EOL,'Failed tests :',PHP_EOL,implode(PHP_EOL,array_map(static fn(string $name) : string => str_repeat(chr(32),4).$name,array_unique($failures))),PHP_EOL;
}

printf(PHP_EOL.'%s driver , PHP %s'.PHP_EOL.'%d passed , %d failed , %d skipped , %d assertions , %.2f s , %.1f MB'.PHP_EOL,Loop::name(),PHP_VERSION,$counts['passed'],$counts['failed'],$counts['skipped'],Suite::$assertions,(hrtime(true) - $started) / 1e9,memory_get_peak_usage() / 1048576);

exit($counts['failed'] > 0 ? 1 : 0);

?>