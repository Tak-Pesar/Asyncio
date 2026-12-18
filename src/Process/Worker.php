<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

final class Worker {
	private static mixed $input = null;
	private static mixed $output = null;
	private static ? int $task = null;
	private static int $limit = 1 << 26;

	public static function isWorker() : bool {
		return is_null(self::$output) === false;
	}
	public static function getTask() : ? int {
		return self::$task;
	}
	public static function emit(mixed $message) : void {
		if(is_null(self::$task)){
			throw new \LogicException('Messages can only be sent from a task running inside a worker');
		}
		self::send(array('type'=>'progress','id'=>self::$task,'value'=>$message));
	}
	public static function main(array $arguments) : never {
		self::$input = fopen('php://stdin','rb');
		self::$output = fopen('php://stdout','wb');
		self::$limit = max(1024,intval(array_shift($arguments) ?? self::$limit));
		ob_start(static function(string $buffer) : string {
			$buffer === strval(null) || fwrite(STDERR,$buffer);
			return strval(null);
		},1);
		try {
			foreach($arguments as $file){
				require_once $file;
			}
		} catch(\Throwable $error){
			fwrite(STDERR,'The worker bootstrap failed : '.$error->getMessage().PHP_EOL);
			exit(70);
		}
		self::send(array('type'=>'ready','pid'=>getmypid()));
		while(is_null($message = self::receive()) === false){
			switch($message['type'] ?? null){
				case 'task':
					self::execute($message);
					break;
				case 'ping':
					self::send(array('type'=>'pong','memory'=>memory_get_usage(true)));
					break;
				case 'stop':
					exit(0);
			}
		}
		exit(0);
	}
	private static function execute(array $message) : void {
		self::$task = intval($message['id']);
		$started = microtime(true);
		try {
			$task = $message['task'];
			if(is_string($task) and str_contains($task,'::')){
				$task = explode('::',$task,2);
			}
			if(is_callable($task) === false){
				throw new \BadFunctionCallException('The task '.(is_string($task) ? $task : get_debug_type($task)).' is not callable inside the worker');
			}
			$reply = array('type'=>'result','id'=>self::$task,'value'=>call_user_func_array($task,$message['arguments']));
			$reply['duration'] = microtime(true) - $started;
			$reply['memory'] = memory_get_peak_usage(true);
			try {
				$frame = serialize($reply);
			} catch(\Throwable $error){
				throw new \UnexpectedValueException('The result of the task can not be serialized : '.$error->getMessage());
			}
			if(strlen($frame) > self::$limit){
				throw new \LengthException('The result of the task is larger than '.self::$limit.' bytes');
			}
			self::write($frame);
		} catch(\Throwable $error){
			self::send(array('type'=>'error','id'=>self::$task,'class'=>get_class($error),'message'=>$error->getMessage(),'code'=>is_int($error->getCode()) ? $error->getCode() : 0,'origin'=>$error->getFile().chr(58).$error->getLine(),'trace'=>$error->getTraceAsString(),'duration'=>microtime(true) - $started));
		} finally {
			self::$task = null;
		}
	}
	private static function send(array $message) : void {
		self::write(serialize($message));
	}
	private static function write(string $frame) : void {
		$data = pack('N',strlen($frame)).$frame;
		for($written = 0;$written < strlen($data);$written += $result){
			$result = fwrite(self::$output,substr($data,$written));
			if($result === false or $result === 0){
				exit(74);
			}
		}
		fflush(self::$output);
	}
	private static function receive() : ? array {
		$header = self::read(4);
		if(is_null($header)){
			return null;
		}
		$length = unpack('N',$header)[1];
		if($length > self::$limit){
			exit(76);
		}
		$frame = self::read($length);
		if(is_null($frame)){
			return null;
		}
		try {
			$message = @unserialize($frame);
		} catch(\Throwable $error){
			$message = array('type'=>'broken','message'=>$error->getMessage());
		}
		if(is_array($message) and ($message['type'] ?? null) === 'task' and ($message['task'] ?? null) instanceof \__PHP_Incomplete_Class){
			self::send(array('type'=>'error','id'=>intval($message['id']),'class'=>\Error::class,'message'=>'The task class is not known inside the worker , load it with the bootstrap option','code'=>0,'origin'=>null,'trace'=>null,'duration'=>0.0));
			return array('type'=>'skip');
		}
		return is_array($message) ? $message : array('type'=>'broken');
	}
	private static function read(int $length) : ? string {
		$data = strval(null);
		while(strlen($data) < $length){
			$chunk = fread(self::$input,$length - strlen($data));
			if($chunk === false or ($chunk === strval(null) and feof(self::$input))){
				return null;
			}
			$data .= $chunk;
		}
		return $data;
	}
}

?>