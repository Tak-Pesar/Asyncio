<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests\Tasks;

use Tak\Asyncio\Process\Worker;

function square(int $number,int $pause = 0) : int {
	usleep($pause * 1000);
	return $number * $number;
}

function identity() : array {
	return array('pid'=>getmypid(),'worker'=>Worker::isWorker(),'task'=>Worker::getTask());
}

function progress(int $steps) : string {
	for($step = 1;$step <= $steps;$step++){
		Worker::emit(array('step'=>$step,'of'=>$steps));
	}
	echo 'printed by the task'.PHP_EOL;
	return 'finished';
}

function fail(string $message) : never {
	throw new \DomainException($message,42);
}

function crash(int $code = 9) : never {
	$code > 0 and function_exists('posix_kill') ? posix_kill(getmypid(),$code) : exit(3);
	sleep(5);
	exit(3);
}

function once(string $file) : string {
	if(is_file($file)){
		return 'second attempt';
	}
	touch($file);
	exit(4);
}

function spin() : never {
	while(true){
		usleep(1000);
	}
}

function blob(int $size) : string {
	return str_repeat('b',$size);
}

function closure() : mixed {
	return static fn() : int => 1;
}

function record(string $file,string $label,int $pause = 0) : string {
	file_put_contents($file,$label.PHP_EOL,FILE_APPEND | LOCK_EX);
	usleep($pause * 1000);
	return $label;
}

final class Multiplier {
	public function __construct(private int $factor){
	}
	public function __invoke(int $value) : int {
		return $value * $this->factor;
	}
	public static function triple(int $value) : int {
		return $value * 3;
	}
}

?>