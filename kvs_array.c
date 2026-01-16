

#include "kvstore.h"


// singleton

kvs_array_t global_array = {0};

int kvs_array_create(kvs_array_t *inst) {

	if (!inst) return -1;
	if (inst->table) {
		printf("table has alloc\n");
		return -1;
	}	
	inst->table = kvs_malloc(KVS_ARRAY_SIZE * sizeof(kvs_array_item_t));
	if (!inst->table) {
		return -1;
	}

	inst->total = 0;

	return 0;
}

void kvs_array_destory(kvs_array_t *inst) {

	if (!inst) return ;

	if (inst->table) {
		kvs_free(inst->table);
	}

}


/*
 * @return: <0, error; =0, success; >0, exist
 */

int kvs_array_set(kvs_array_t *inst, CharP*key, CharP*value) {

	if (inst == NULL || key == NULL || value == NULL) return -1;
	if (inst->total == KVS_ARRAY_SIZE) return -1;

	CharP*str = kvs_array_get(inst, key);
	if (str) {
		return 1; // 
	}

	CharP desKey = {};
	if (copyChar(&desKey, key) != 0) return -2;

	CharP desValue = {};
	if (copyChar(&desValue, value) != 0) return -2;

	int i = 0;
	for (i = 0;i < inst->total;i ++) {
		if (inst->table[i].key.buffer == NULL) {
			
			inst->table[i].key = desKey;
			inst->table[i].value = desValue;
			inst->total ++;
			
			return 0;
		}
	}

	if (i == inst->total && i < KVS_ARRAY_SIZE) {

		inst->table[i].key = desKey;
		inst->table[i].value = desValue;
		inst->total ++;
	}

	return 0;
}

CharP* kvs_array_get(kvs_array_t *inst, CharP*key) {

	if (inst == NULL || key == NULL) return NULL;

	int i = 0;
	for (i = 0;i < inst->total;i ++) {
		if (inst->table[i].key.buffer == NULL) {
			continue;
		}
		if(isSameChar(&inst->table[i].key,key) == 0){
			return &inst->table[i].value;
		}
	}

	return NULL;
}


/*
 * @return < 0, error;  =0,  success; >0, no exist
 */

int kvs_array_del(kvs_array_t *inst, CharP*key) {

	if (inst == NULL || key == NULL) return -1;

	int i = 0;
	for (i = 0;i < inst->total;i ++) {

		if (isSameChar(&inst->table[i].key, &key) == 0) {

			destroyChar(&inst->table[i].key);

			destroyChar(&inst->table[i].value);
// error: > 1024
			if (inst->total-1 == i) {
				inst->total --;
			}
			

			return 0;
		}
	}

	return i;
}


/*
 * @return : < 0, error; =0, success; >0, no exist 
 */

int kvs_array_mod(kvs_array_t *inst, CharP*key, CharP*value) {

	if (inst == NULL || key == NULL || value == NULL) return -1;
// error: > 1024
	if (inst->total == 0) {
		return KVS_ARRAY_SIZE;
	}
	

	int i = 0;
	for (i = 0;i < inst->total;i ++) {

		if (inst->table[i].key.buffer == NULL) {
			continue;
		}

		if (isSameChar(&inst->table[i].key, key) == 0) {

			destroyChar(&inst->table[i].value);

			CharP newValue = {};
			if (copyChar(&newValue, value) != 0)
				return -2;

			inst->table[i].value = newValue;
			return 0;
		}

	}

	return i;
}


/*
 * @return 0: exist, 1: no exist
 */
int kvs_array_exist(kvs_array_t *inst, CharP*key) {

	if (!inst || !key) return -1;
	
	CharP*str = kvs_array_get(inst, key);
	if (!str) {
		return 1; // 
	}
	return 0;
}


